//! Streaming JSON decoder for active series shard responses.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/shard_active_series_response_decoder.go.

pub const DEFAULT_ACTIVE_SERIES_CHUNK_MAX_BUFFER_SIZE: usize = 1024 * 1024;
pub const MAX_ACTIVE_SERIES_FRAME_SIZE: u64 = 16 * 1024 * 1024;

const QUOTE: u8 = 0x22;
const BACKSLASH: u8 = 0x5C;

#[derive(Clone, Debug)]
pub struct ShardActiveSeriesResponseDecoder {
    input: Vec<u8>,
    pos: usize,
    str_buff: Vec<u8>,
    err: Option<String>,
    pub chunk_buffer_max_size: usize,
}

impl ShardActiveSeriesResponseDecoder {
    pub fn new(input: impl Into<Vec<u8>>) -> Self {
        Self {
            input: input.into(),
            pos: 0,
            str_buff: Vec::new(),
            err: None,
            chunk_buffer_max_size: DEFAULT_ACTIVE_SERIES_CHUNK_MAX_BUFFER_SIZE,
        }
    }

    pub fn decode(&mut self) -> Result<(), String> {
        let c = self.next_token();
        if let Some(err) = self.err.clone() {
            return Err(err);
        }
        if c != b'{' {
            return Err(format!("decode: expected '{{', found {}", c as char));
        }
        while self.err.is_none() {
            let key = self.read_string();
            if let Some(err) = self.err.clone() {
                return Err(err);
            }
            match key.as_str() {
                "data" => {
                    self.read_data();
                    return self.result();
                }
                "error" => {
                    self.read_error();
                    return self.result();
                }
                _ => self.skip_value(),
            }
            let c = self.next_token();
            if c == b',' {
                continue;
            }
            if c == b'}' {
                break;
            }
        }
        if let Some(err) = self.err.clone() {
            return Err(err);
        }
        Err("expected data field at top level".to_string())
    }

    pub fn stream_data(&mut self) -> Result<Vec<Vec<u8>>, String> {
        let mut chunks = Vec::new();
        let mut chunk = Vec::new();
        let mut first_item = true;
        let mut expects_comma = false;
        while self.err.is_none() {
            match self.next_token() {
                b']' => {
                    if !chunk.is_empty() {
                        chunks.push(chunk);
                    }
                    return self.result().map(|_| chunks);
                }
                b'{' => {
                    if !first_item {
                        chunk.push(b',');
                    } else {
                        first_item = false;
                    }
                    chunk.push(b'{');
                    self.read_object(&mut chunk);
                    if self.err.is_some() {
                        return self.result().map(|_| chunks);
                    }
                    expects_comma = true;
                }
                b',' => {
                    if expects_comma {
                        expects_comma = false;
                    } else {
                        self.stick_error("streamData: unexpected comma");
                        return self.result().map(|_| chunks);
                    }
                }
                other => {
                    self.stick_error(format!(
                        "streamData: expected '{{' or ',', found {}",
                        other as char
                    ));
                    return self.result().map(|_| chunks);
                }
            }
            if chunk.len() >= self.chunk_buffer_max_size {
                chunks.push(std::mem::take(&mut chunk));
                first_item = true;
            }
        }
        self.result().map(|_| chunks)
    }

    pub fn stream_framed_data(&mut self) -> Result<Vec<Vec<u8>>, String> {
        let mut chunks = Vec::new();
        let mut chunk = Vec::new();
        let mut first_item = true;
        loop {
            if self.pos == self.input.len() {
                if !chunk.is_empty() {
                    chunks.push(chunk);
                }
                return self.result().map(|_| chunks);
            }
            let n = match self.read_uvarint() {
                Ok(n) => n,
                Err(err) => {
                    self.stick_error(err);
                    return self.result().map(|_| chunks);
                }
            };
            if n > MAX_ACTIVE_SERIES_FRAME_SIZE {
                self.stick_error(format!(
                    "streamFramedData: series frame size {n} exceeds maximum {MAX_ACTIVE_SERIES_FRAME_SIZE}"
                ));
                return self.result().map(|_| chunks);
            }
            if !first_item {
                chunk.push(b',');
            } else {
                first_item = false;
            }
            if self.pos as u64 + n > self.input.len() as u64 {
                self.stick_error("EOF");
                return self.result().map(|_| chunks);
            }
            chunk.extend_from_slice(&self.input[self.pos..self.pos + n as usize]);
            self.pos += n as usize;
            if chunk.len() >= self.chunk_buffer_max_size {
                chunks.push(std::mem::take(&mut chunk));
                first_item = true;
            }
        }
    }

    pub fn result(&self) -> Result<(), String> {
        match &self.err {
            Some(err) => Err(err.clone()),
            None => Ok(()),
        }
    }

    fn stick_error(&mut self, err: impl Into<String>) {
        if self.err.is_none() {
            self.err = Some(err.into());
        }
    }

    fn read_data(&mut self) {
        if self.next_token() != b':' {
            self.stick_error(format!(
                "readData: expected ':', found {}",
                self.input
                    .get(self.pos.saturating_sub(1))
                    .copied()
                    .unwrap_or(0) as char
            ));
            return;
        }
        if self.next_token() != b'[' {
            self.stick_error("expected data field to contain an array");
        }
    }

    fn read_error(&mut self) {
        if self.next_token() != b':' {
            self.stick_error(format!(
                "readError: expected ':', found {}",
                self.input
                    .get(self.pos.saturating_sub(1))
                    .copied()
                    .unwrap_or(0) as char
            ));
            return;
        }
        let message = self.read_string();
        self.stick_error(format!("error in partial response: {message}"));
    }
    fn next_token(&mut self) -> u8 {
        loop {
            let c = self.read_byte();
            if self.err.is_some() {
                return 0;
            }
            match c {
                b' ' | b'\n' | b'\t' | b'\r' => continue,
                _ => return c,
            }
        }
    }

    fn read_byte(&mut self) -> u8 {
        if self.pos >= self.input.len() {
            self.stick_error("EOF");
            return 0;
        }
        let b = self.input[self.pos];
        self.pos += 1;
        b
    }

    fn unread_byte(&mut self) {
        if self.pos > 0 {
            self.pos -= 1;
        }
    }

    fn read_string(&mut self) -> String {
        if self.next_token() != QUOTE {
            self.stick_error(format!("readString: expected '{}'", QUOTE as char));
            return String::new();
        }
        self.str_buff.clear();
        while self.err.is_none() {
            let c = self.read_byte();
            if self.err.is_some() {
                break;
            }
            match c {
                QUOTE => return String::from_utf8_lossy(&self.str_buff).to_string(),
                BACKSLASH => {
                    let escaped = self.read_byte();
                    if self.err.is_some() {
                        break;
                    }
                    self.read_escaped_char(escaped);
                }
                _ => self.str_buff.push(c),
            }
        }
        self.stick_error("readString: unexpected end of input");
        String::new()
    }

    fn read_escaped_char(&mut self, c: u8) {
        match c {
            b'u' => {
                let r = self.read_u4();
                if self.err.is_some() {
                    return;
                }
                let mut code = r;
                if (0xD800..=0xDBFF).contains(&r) {
                    let next = self.read_byte();
                    if self.err.is_some() {
                        return;
                    }
                    if next != BACKSLASH {
                        self.unread_byte();
                        self.append_rune(r);
                        return;
                    }
                    let next = self.read_byte();
                    if self.err.is_some() {
                        return;
                    }
                    if next != b'u' {
                        self.append_rune(r);
                        self.read_escaped_char(next);
                        return;
                    }
                    let r2 = self.read_u4();
                    if self.err.is_some() {
                        return;
                    }
                    if !(0xDC00..=0xDFFF).contains(&r2) {
                        self.append_rune(r);
                        self.append_rune(r2);
                        return;
                    }
                    code = 0x10000 + ((r - 0xD800) << 10) + (r2 - 0xDC00);
                }
                self.append_rune(code);
            }
            QUOTE => self.str_buff.push(QUOTE),
            BACKSLASH => self.str_buff.push(BACKSLASH),
            b'/' => self.str_buff.push(b'/'),
            b'b' => self.str_buff.push(0x08),
            b'f' => self.str_buff.push(0x0C),
            b'n' => self.str_buff.push(b'\n'),
            b'r' => self.str_buff.push(b'\r'),
            b't' => self.str_buff.push(b'\t'),
            _ => self.stick_error(format!(
                "readEscapedChar: invalid escape char after {}",
                BACKSLASH as char
            )),
        }
    }

    fn read_u4(&mut self) -> u32 {
        let mut ret = 0u32;
        for _ in 0..4 {
            let c = self.read_byte();
            if self.err.is_some() {
                return 0;
            }
            ret = ret * 16
                + match c {
                    b'0'..=b'9' => (c - b'0') as u32,
                    b'a'..=b'f' => (c - b'a' + 10) as u32,
                    b'A'..=b'F' => (c - b'A' + 10) as u32,
                    _ => {
                        self.stick_error(format!(
                            "readU4: expects 0~9 or a~f, but found {}",
                            c as char
                        ));
                        return 0;
                    }
                };
        }
        ret
    }

    fn append_rune(&mut self, r: u32) {
        let r = if r > 0x10FFFF || (0xD800..=0xDFFF).contains(&r) {
            0xFFFD
        } else {
            r
        };
        if let Some(ch) = char::from_u32(r) {
            let mut buf = [0u8; 4];
            self.str_buff
                .extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
        }
    }

    fn read_object(&mut self, buf: &mut Vec<u8>) {
        let mut inner = 1;
        while self.err.is_none() {
            let c = self.read_byte();
            if self.err.is_some() {
                return;
            }
            buf.push(c);
            match c {
                QUOTE => self.read_string_bytes(buf),
                b'{' => inner += 1,
                b'}' => {
                    inner -= 1;
                    if inner == 0 {
                        return;
                    }
                }
                _ => {}
            }
        }
    }

    fn read_string_bytes(&mut self, buf: &mut Vec<u8>) {
        while self.err.is_none() {
            let c = self.read_byte();
            if self.err.is_some() {
                return;
            }
            buf.push(c);
            match c {
                QUOTE => return,
                BACKSLASH => {
                    let escaped = self.read_byte();
                    if self.err.is_some() {
                        return;
                    }
                    buf.push(escaped);
                }
                _ => {}
            }
        }
    }
    fn skip_value(&mut self) {
        if self.next_token() != b':' {
            self.stick_error("skipValue: expected ':'");
            return;
        }
        match self.next_token() {
            b'{' => self.skip_object(),
            b'[' => self.skip_array(),
            QUOTE => self.skip_string(),
            _ => {
                let mut c = self.next_token();
                while self.err.is_none() {
                    if c == b',' || c == b'}' {
                        self.unread_byte();
                        break;
                    }
                    c = self.next_token();
                }
            }
        }
    }

    fn skip_object(&mut self) {
        let mut sink = Vec::new();
        self.read_object(&mut sink);
    }

    fn skip_array(&mut self) {
        let mut inner = 1;
        while self.err.is_none() {
            match self.read_byte() {
                QUOTE => self.read_string_bytes(&mut Vec::new()),
                b'[' => inner += 1,
                b']' => {
                    inner -= 1;
                    if inner == 0 {
                        return;
                    }
                }
                _ => {}
            }
        }
    }

    fn skip_string(&mut self) {
        self.unread_byte();
        let _ = self.read_string();
    }

    fn read_uvarint(&mut self) -> Result<u64, String> {
        let mut value = 0u64;
        let mut shift = 0u32;
        loop {
            if self.pos >= self.input.len() {
                return Err("unexpected EOF".to_string());
            }
            let b = self.input[self.pos];
            self.pos += 1;
            if b < 0x80 {
                if shift == 63 && b > 1 {
                    return Err("binary: varint overflows a 64-bit integer".to_string());
                }
                return Ok(value | ((b as u64) << shift));
            }
            value |= ((b & 0x7f) as u64) << shift;
            shift += 7;
            if shift >= 64 {
                return Err("binary: varint overflows a 64-bit integer".to_string());
            }
        }
    }
}
