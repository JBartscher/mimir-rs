//! Ported from github.com/prometheus/prometheus/promql/query_logger.go
//!
//! File-backed active query tracker used by Mimir's querier and ruler.

use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

pub const ENTRY_SIZE: usize = 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub query: String,
    pub timestamp: i64,
}

pub type QueryLogFn = Arc<dyn Fn(&str) + Send + Sync>;

pub struct ActiveQueryTracker {
    path: PathBuf,
    state: Mutex<TrackerState>,
    available: Condvar,
    max_concurrent: usize,
    logger: Option<QueryLogFn>,
    cancel_flags: Mutex<HashMap<usize, Arc<AtomicBool>>>,
}

#[derive(Debug)]
struct TrackerState {
    bytes: Vec<u8>,
    free: VecDeque<usize>,
    closed: bool,
}

impl ActiveQueryTracker {
    pub fn new_with_path(
        local_storage_path: impl AsRef<Path>,
        max_concurrent: usize,
    ) -> Result<Self, String> {
        let dir = local_storage_path.as_ref();
        std::fs::create_dir_all(dir)
            .map_err(|e| format!("create active query log directory: {e}"))?;
        let path = dir.join("queries.active");
        let filesize = 1 + max_concurrent * ENTRY_SIZE;
        log_unfinished_queries(&path, filesize, None);
        let mut bytes = get_mmapped_file(&path, filesize)?;
        if let Some(first) = bytes.first_mut() {
            *first = b'[';
        }
        let mut free = VecDeque::with_capacity(max_concurrent);
        for i in 0..max_concurrent {
            free.push_back(1 + i * ENTRY_SIZE);
        }
        Ok(Self {
            path,
            state: Mutex::new(TrackerState {
                bytes,
                free,
                closed: false,
            }),
            available: Condvar::new(),
            max_concurrent,
            logger: None,
            cancel_flags: Mutex::new(HashMap::new()),
        })
    }

    pub fn new(max_concurrent: usize) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mimir-promql-active-query-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        Self::new_with_path(dir, max_concurrent).unwrap_or_else(|_| Self {
            path: PathBuf::new(),
            state: Mutex::new(TrackerState {
                bytes: vec![0; 1 + max_concurrent * ENTRY_SIZE],
                free: (0..max_concurrent).map(|i| 1 + i * ENTRY_SIZE).collect(),
                closed: false,
            }),
            available: Condvar::new(),
            max_concurrent,
            logger: None,
            cancel_flags: Mutex::new(HashMap::new()),
        })
    }

    #[doc(hidden)]
    pub fn from_bytes(bytes: Vec<u8>, max_concurrent: usize) -> Self {
        let mut free = VecDeque::with_capacity(max_concurrent);
        for i in 0..max_concurrent {
            free.push_back(1 + i * ENTRY_SIZE);
        }
        Self {
            path: PathBuf::new(),
            state: Mutex::new(TrackerState {
                bytes,
                free,
                closed: false,
            }),
            available: Condvar::new(),
            max_concurrent,
            logger: None,
            cancel_flags: Mutex::new(HashMap::new()),
        }
    }

    #[doc(hidden)]
    pub fn generated_indices(&mut self, max_concurrent: usize) {
        self.max_concurrent = max_concurrent;
        if let Ok(mut state) = self.state.lock() {
            state.free.clear();
            for i in 0..max_concurrent {
                state.free.push_back(1 + i * ENTRY_SIZE);
            }
        }
    }

    pub fn with_logger(mut self, logger: QueryLogFn) -> Self {
        self.logger = Some(logger);
        self
    }

    pub fn get_max_concurrent(&self) -> usize {
        self.max_concurrent
    }

    pub fn insert(&self, query: &str) -> Result<usize, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "query tracker lock poisoned".to_string())?;
        loop {
            if state.closed {
                return Err("query tracker is closed".to_string());
            }
            if let Some(index) = state.free.pop_front() {
                write_entry(&mut state.bytes, index, query);
                return Ok(index);
            }
            state = self
                .available
                .wait(state)
                .map_err(|_| "query tracker lock poisoned".to_string())?;
        }
    }

    pub fn insert_with_cancel_flag(
        &self,
        query: &str,
        cancel_flag: Arc<AtomicBool>,
    ) -> Result<usize, String> {
        let index = self.insert(query)?;
        if let Ok(mut flags) = self.cancel_flags.lock() {
            flags.insert(index, cancel_flag);
        }
        Ok(index)
    }

    pub fn cancel_all(&self) {
        if let Ok(flags) = self.cancel_flags.lock() {
            for cancel in flags.values() {
                cancel.store(true, Ordering::Release);
            }
        }
    }

    pub fn insert_with_cancel(
        &self,
        query: &str,
        cancel: &dyn Fn() -> bool,
    ) -> Result<usize, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "query tracker lock poisoned".to_string())?;
        loop {
            if state.closed {
                return Err("query tracker is closed".to_string());
            }
            if let Some(index) = state.free.pop_front() {
                write_entry(&mut state.bytes, index, query);
                return Ok(index);
            }
            if cancel() {
                return Err("query was canceled".to_string());
            }
            state = self
                .available
                .wait_timeout(state, std::time::Duration::from_millis(10))
                .map_err(|_| "query tracker lock poisoned".to_string())?
                .0;
        }
    }

    pub fn delete(&self, insert_index: usize) {
        if let Ok(mut flags) = self.cancel_flags.lock() {
            flags.remove(&insert_index);
        }
        if let Ok(mut state) = self.state.lock() {
            if insert_index < state.bytes.len() {
                let end = (insert_index + ENTRY_SIZE).min(state.bytes.len());
                for b in &mut state.bytes[insert_index..end] {
                    *b = 0;
                }
            }
            if insert_index > 0 && insert_index < 1 + self.max_concurrent * ENTRY_SIZE {
                state.free.push_back(insert_index);
            }
            self.available.notify_one();
        }
    }

    pub fn close(&self) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "query tracker lock poisoned".to_string())?;
        if state.closed {
            return Ok(());
        }
        state.closed = true;
        self.available.notify_all();
        persist(&self.path, &state.bytes)
            .map_err(|e| format!("close ActiveQueryTracker.closer: {e}"))
    }

    pub fn bytes(&self) -> Vec<u8> {
        self.state
            .lock()
            .map(|s| s.bytes.clone())
            .unwrap_or_default()
    }

    pub fn log_info(&self, message: &str) {
        if let Some(logger) = &self.logger {
            logger(message);
        }
    }
}

fn persist(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)
        .map_err(|e| e.to_string())?;
    file.write_all(bytes).map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())
}

fn write_entry(bytes: &mut [u8], index: usize, query: &str) {
    if index + ENTRY_SIZE > bytes.len() {
        return;
    }
    let entry = new_json_entry(query);
    for b in &mut bytes[index..index + ENTRY_SIZE] {
        *b = 0;
    }
    let end = (index + entry.len()).min(index + ENTRY_SIZE - 1);
    let len = end.saturating_sub(index);
    bytes[index..index + len].copy_from_slice(&entry[..len]);
    bytes[index + ENTRY_SIZE - 1] = b',';
}

pub fn new_json_entry(query: &str) -> Vec<u8> {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let min_entry = new_json_entry_at("", timestamp);
    let max_query = ENTRY_SIZE.saturating_sub(min_entry.len() + 1);
    new_json_entry_at(&trim_string_by_bytes(query, max_query), timestamp)
}

pub fn new_json_entry_at(query: &str, timestamp: i64) -> Vec<u8> {
    let mut out = Vec::with_capacity(query.len() + 32);
    out.extend_from_slice(b"{\"query\":\"");
    for ch in query.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                out.extend_from_slice(format!("\\u{:04x}", c as u32).as_bytes());
            }
            c => {
                let mut buf = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out.extend_from_slice(format!("\",\"timestamp_sec\":{timestamp}}}").as_bytes());
    out
}

pub fn trim_string_by_bytes(value: &str, size: usize) -> String {
    String::from_utf8_lossy(&trim_bytes(value.as_bytes(), size)).into_owned()
}

pub fn trim_bytes(bytes: &[u8], size: usize) -> Vec<u8> {
    if size >= bytes.len() {
        return bytes.to_vec();
    }
    let mut end = size;
    while end > 0 && !is_utf8_char_start(bytes[end]) {
        end -= 1;
    }
    bytes[..end].to_vec()
}

fn is_utf8_char_start(byte: u8) -> bool {
    (byte as i8) >= -0x40
}

pub fn parse_broken_json(broken: &[u8]) -> (String, bool) {
    let mut queries: Vec<u8> = broken.iter().copied().filter(|b| *b != 0).collect();
    if !queries.is_empty() {
        queries.pop();
        queries.push(b']');
    }
    if queries.len() <= 1 {
        return ("[]".to_string(), false);
    }
    (String::from_utf8_lossy(&queries).into_owned(), true)
}

fn log_unfinished_queries(path: &Path, filesize: usize, logger: Option<&dyn Fn(&str)>) {
    if !path.exists() {
        return;
    }
    let mut bytes = vec![0u8; filesize];
    if let Ok(mut file) = File::open(path) {
        if file.read(&mut bytes).is_err() {
            if let Some(log) = logger {
                log("Failed to read query log file");
            }
            return;
        }
    }
    let (queries, exists) = parse_broken_json(&bytes);
    if exists {
        if let Some(log) = logger {
            log(&format!(
                "These queries didn't finish in prometheus' last run: {queries}"
            ));
        }
    }
}

pub trait SyncWriter {
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<usize, String>;
    fn sync(&mut self) -> Result<(), String>;
}

impl SyncWriter for File {
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<usize, String> {
        self.write(bytes).map_err(|e| e.to_string())
    }

    fn sync(&mut self) -> Result<(), String> {
        self.sync_all().map_err(|e| e.to_string())
    }
}

pub fn allocate_query_log_file<W: SyncWriter>(file: &mut W, filesize: usize) -> Result<(), String> {
    let zeroes = vec![0u8; filesize.min(32 * 1024)];
    let mut remaining = filesize;
    while remaining > 0 {
        let take = remaining.min(zeroes.len());
        let n = file.write_bytes(&zeroes[..take])?;
        if n != take {
            return Err("short write".to_string());
        }
        remaining -= n;
    }
    file.sync()
}

pub fn get_mmapped_file(path: &Path, filesize: usize) -> Result<Vec<u8>, String> {
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(true)
        .open(path)
        .map_err(|e| e.to_string())?;
    allocate_query_log_file(&mut file, filesize)?;
    let mut bytes = vec![0u8; filesize];
    let mut read = File::open(path).map_err(|e| e.to_string())?;
    let _ = read.read(&mut bytes);
    Ok(bytes)
}
