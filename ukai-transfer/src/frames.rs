//! The stream between the two sides: pieces of the archive, with control messages between them.

use std::io::{self, Read, Write};

use serde::{Deserialize, Serialize};

const DATA: u8 = 0;
const CONTROL: u8 = 1;
const MAX_FRAME_BYTES: usize = 256 << 10;
const HEADER_BYTES: usize = 5;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Total {
    pub(crate) entries: u64,
    pub(crate) bytes: u64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Control {
    /// An archive follows, with about this many bytes of files.
    Start { bytes: u64 },
    /// The archive above is complete and the repository held still.
    Commit { sent: Total },
    /// Forget the archive above; another one follows.
    Restart,
    /// Nothing follows.
    Failed { message: String },
}

pub(crate) fn write_control(out: &mut impl Write, control: &Control) -> io::Result<()> {
    write_frame(out, CONTROL, &serde_json::to_vec(control)?)
}

fn write_frame(out: &mut impl Write, kind: u8, payload: &[u8]) -> io::Result<()> {
    out.write_all(&[kind])?;
    out.write_all(&(payload.len() as u32).to_be_bytes())?;
    out.write_all(payload)
}

/// Cuts what is written into data frames.
pub(crate) struct FrameWriter<'a, W>(pub(crate) &'a mut W);

impl<W: Write> Write for FrameWriter<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let piece = &bytes[..bytes.len().min(MAX_FRAME_BYTES)];
        if !piece.is_empty() {
            write_frame(self.0, DATA, piece)?;
        }
        Ok(piece.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

/// Reads data frames up to the next control message, where it ends.
pub(crate) struct FrameReader<'a, R> {
    input: &'a mut R,
    left: usize,
    control: Option<Control>,
}

impl<'a, R: Read> FrameReader<'a, R> {
    pub(crate) fn new(input: &'a mut R) -> Self {
        Self {
            input,
            left: 0,
            control: None,
        }
    }

    /// The control message that ended the data, if it was reached.
    pub(crate) fn reached(&mut self) -> Option<Control> {
        self.control.take()
    }

    /// The next control message, past any data before it.
    pub(crate) fn control(&mut self) -> io::Result<Control> {
        io::copy(self, &mut io::sink())?;
        self.reached()
            .ok_or_else(|| io::ErrorKind::UnexpectedEof.into())
    }

    fn next_frame(&mut self) -> io::Result<()> {
        let mut header = [0; HEADER_BYTES];
        self.input.read_exact(&mut header)?;
        let [kind, length @ ..] = header;
        let length = u32::from_be_bytes(length) as usize;
        if length > MAX_FRAME_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        match kind {
            DATA => self.left = length,
            CONTROL => {
                let mut payload = vec![0; length];
                self.input.read_exact(&mut payload)?;
                self.control = Some(serde_json::from_slice(&payload)?);
            }
            _ => return Err(io::ErrorKind::InvalidData.into()),
        }
        Ok(())
    }
}

impl<R: Read> Read for FrameReader<'_, R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        while self.left == 0 {
            if self.control.is_some() {
                return Ok(0);
            }
            self.next_frame()?;
        }
        let wanted = buffer.len().min(self.left);
        let read = self.input.read(&mut buffer[..wanted])?;
        if read == 0 && wanted > 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.left -= read;
        Ok(read)
    }
}
