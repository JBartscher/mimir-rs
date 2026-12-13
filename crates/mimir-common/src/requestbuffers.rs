//! Pooled byte buffers for request handling.
//!
//! Ported from github.com/grafana/mimir/pkg/util/requestbuffers.go

use std::sync::{Arc, Mutex};

pub const DEFAULT_POOL_BUFFER_CAP: usize = 256 * 1024;

pub type SharedBytes = Arc<Mutex<Vec<u8>>>;

pub trait Pool: Send + Sync {
    fn get(&self) -> SharedBytes;
    fn put(&self, s: SharedBytes);
}

pub struct BufferPool {
    max_buffer_cap: usize,
    buffers: Mutex<Vec<SharedBytes>>,
}

impl BufferPool {
    /// max_buffer_capacity 0 means no maximum capacity.
    pub fn new(max_buffer_capacity: usize) -> Self {
        Self {
            max_buffer_cap: max_buffer_capacity,
            buffers: Mutex::new(Vec::new()),
        }
    }
}

impl Pool for BufferPool {
    fn get(&self) -> SharedBytes {
        self.buffers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop()
            .unwrap_or_else(|| Arc::new(Mutex::new(Vec::with_capacity(DEFAULT_POOL_BUFFER_CAP))))
    }

    fn put(&self, s: SharedBytes) {
        let capacity = s.lock().unwrap_or_else(|e| e.into_inner()).capacity();
        if self.max_buffer_cap > 0 && capacity > self.max_buffer_cap {
            return;
        }
        self.buffers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(s);
    }
}

#[derive(Clone)]
pub struct PooledBuffer {
    data: SharedBytes,
}

impl PooledBuffer {
    pub fn capacity(&self) -> usize {
        self.data
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .capacity()
    }

    pub fn len(&self) -> usize {
        self.data.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn extend_from_slice(&self, bytes: &[u8]) {
        self.data
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend_from_slice(bytes);
    }

    pub fn as_ptr(&self) -> *const u8 {
        self.data.lock().unwrap_or_else(|e| e.into_inner()).as_ptr()
    }
}

struct RequestBuffersInner {
    pool: Option<Arc<dyn Pool>>,
    buffers: Vec<PooledBuffer>,
}

#[derive(Clone)]
pub struct RequestBuffers {
    inner: Arc<Mutex<RequestBuffersInner>>,
    taint_on_cleanup: Arc<Mutex<Vec<u8>>>,
}

impl Default for RequestBuffers {
    fn default() -> Self {
        Self::new(None)
    }
}

impl RequestBuffers {
    pub fn new(pool: Option<Arc<dyn Pool>>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(RequestBuffersInner {
                pool,
                buffers: Vec::new(),
            })),
            taint_on_cleanup: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn with_pool(pool: Arc<dyn Pool>) -> Self {
        Self::new(Some(pool))
    }

    /// Returns a buffer with len 0 and capacity >= size.
    pub fn get(&self, size: usize) -> PooledBuffer {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let data = match inner.pool.as_ref() {
            Some(pool) => pool.get(),
            None => Arc::new(Mutex::new(Vec::new())),
        };
        let buffer = PooledBuffer { data };
        {
            let mut raw = buffer.data.lock().unwrap_or_else(|e| e.into_inner());
            raw.clear();
            let capacity = raw.capacity();
            let len = raw.len();
            if capacity < size {
                raw.reserve(size - len);
            }
        }
        inner.buffers.push(buffer.clone());
        buffer
    }

    pub fn cleanup(&self) {
        let (buffers, pool) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            (std::mem::take(&mut inner.buffers), inner.pool.clone())
        };
        let taint = self
            .taint_on_cleanup
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for buffer in buffers {
            {
                let mut raw = buffer.data.lock().unwrap_or_else(|e| e.into_inner());
                if !taint.is_empty() {
                    for (i, byte) in raw.iter_mut().enumerate() {
                        *byte = taint[i % taint.len()];
                    }
                }
                raw.clear();
            }
            if let Some(pool) = pool.as_ref() {
                pool.put(Arc::clone(&buffer.data));
            }
        }
    }

    pub fn set_taint(&self, taint: &[u8]) {
        *self
            .taint_on_cleanup
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = taint.to_vec();
    }
}
