//! Sequential reader helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/storegateway/io.go.

use std::io::{self, BufRead, Read};

/// Go: offsetTrackingReader.
pub struct OffsetTrackingReader<R: Read> {
    pub offset: u64,
    pub r: io::BufReader<R>,
}

impl<R: Read> OffsetTrackingReader<R> {
    pub fn new(reader: R, capacity: usize) -> Self {
        Self {
            offset: 0,
            r: io::BufReader::with_capacity(capacity, reader),
        }
    }

    /// Go: SkipTo.
    pub fn skip_to(&mut self, at: u64) -> io::Result<()> {
        if at < self.offset {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("cannot reverse reader: offset {}, at {}", self.offset, at),
            ));
        }
        let mut remaining = at - self.offset;
        while remaining > 0 {
            let available = self.r.fill_buf()?;
            if available.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "discarding sequence reader: unexpected EOF",
                ));
            }
            let n = available.len().min(remaining as usize);
            self.r.consume(n);
            self.offset += n as u64;
            remaining -= n as u64;
        }
        Ok(())
    }

    /// Go: ReadByte.
    pub fn read_byte(&mut self) -> io::Result<u8> {
        let mut byte = [0u8; 1];
        let n = self.r.read(&mut byte)?;
        self.offset += n as u64;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF"));
        }
        Ok(byte[0])
    }

    /// Go: Read.
    pub fn read_bytes(&mut self, p: &mut [u8]) -> io::Result<usize> {
        let n = self.r.read(p)?;
        self.offset += n as u64;
        Ok(n)
    }

    /// Go: Reset.
    pub fn reset(&mut self, offset: u64, reader: R) {
        self.r.get_mut();
        self.r = io::BufReader::with_capacity(8 * 1024, reader);
        self.offset = offset;
    }
}
