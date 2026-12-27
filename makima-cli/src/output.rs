//! Lines on their way to whoever ran a command, and answers.

use std::fmt::Display;
use std::io::{self, ErrorKind, Write};

const YES_ANSWERS: [&str; 2] = ["y", "yes"];

/// Writes each of `lines` to `out`. False once the reader went away, as
/// `makima models | head` does: the rest is not wanted, so that is no error.
pub fn print_lines(
    out: &mut impl Write,
    lines: impl IntoIterator<Item = impl Display>,
) -> io::Result<bool> {
    for line in lines {
        match writeln!(out, "{line}") {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::BrokenPipe => return Ok(false),
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

pub fn is_yes(answer: &str) -> bool {
    YES_ANSWERS.contains(&answer.trim().to_lowercase().as_str())
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    /// Takes one line, then fails every write with `kind`.
    struct ClosesAfterOneLine {
        written: Vec<u8>,
        kind: ErrorKind,
    }

    impl Write for ClosesAfterOneLine {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.written.contains(&b'\n') {
                return Err(io::Error::from(self.kind));
            }
            self.written.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A reader that goes away, as `head` does, ends the listing quietly;
    /// any other write failure is still an error.
    #[test_case(ErrorKind::BrokenPipe => matches Ok(false) ; "reader_gone")]
    #[test_case(ErrorKind::Other => matches Err(_) ; "write_failed")]
    fn print_lines_stops_when_the_reader_goes_away(kind: ErrorKind) -> io::Result<bool> {
        const LINES: [&str; 3] = ["a/one", "a/two", "a/three"];
        let mut out = ClosesAfterOneLine {
            written: Vec::new(),
            kind,
        };
        let printed = print_lines(&mut out, LINES);
        assert_eq!(out.written, b"a/one\n");
        printed
    }
}
