use std::mem;

const LINE_END: u8 = b'\n';

/// Puts lines together that come in pieces, which may cut a letter in two.
#[derive(Default)]
pub struct Lines {
    begun: Vec<u8>,
}

impl Lines {
    /// The lines that are whole now, without their ends.
    #[must_use]
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Vec<u8>> {
        let mut parts = bytes.split(|byte| *byte == LINE_END);
        self.begun.extend(parts.next().unwrap_or_default());
        parts
            .map(|part| mem::replace(&mut self.begun, part.to_vec()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_whole_wherever_they_were_cut() {
        let text = "één\n\ntwo\nrest".as_bytes();
        for at in 0..=text.len() {
            let mut lines = Lines::default();
            let mut found = lines.push(&text[..at]);
            found.extend(lines.push(&text[at..]));
            assert_eq!(found, ["één".as_bytes(), b"", b"two"], "cut at {at}");
        }
    }
}
