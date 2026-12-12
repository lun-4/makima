use std::fs::File;
use std::io::{self, Write};

use crate::session::writer::SessionIo;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GatedCall {
    Write,
    Position,
}

/// A session log that pauses every {gated} call: it signals `entered`, then
/// waits for `release`. Without a file, writes are discarded.
pub struct GateIo {
    file: Option<File>,
    gated: GatedCall,
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
}

impl GateIo {
    pub fn new(
        file: Option<File>,
        gated: GatedCall,
        entered: flume::Sender<()>,
        release: flume::Receiver<()>,
    ) -> Self {
        Self {
            file,
            gated,
            entered,
            release,
        }
    }

    fn pass(&self, call: GatedCall) -> io::Result<()> {
        if call == self.gated {
            self.entered.send(()).map_err(io::Error::other)?;
            self.release.recv().map_err(io::Error::other)?;
        }
        Ok(())
    }
}

impl SessionIo for GateIo {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.pass(GatedCall::Write)?;
        match &mut self.file {
            Some(file) => file.write(bytes),
            None => Ok(bytes.len()),
        }
    }

    fn sync(&mut self) -> io::Result<()> {
        self.file.as_ref().map_or(Ok(()), File::sync_all)
    }

    fn position(&mut self) -> io::Result<u64> {
        self.pass(GatedCall::Position)?;
        match &self.file {
            Some(file) => Ok(file.metadata()?.len()),
            None => Err(io::ErrorKind::Unsupported.into()),
        }
    }
}
