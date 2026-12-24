//! Bounded, windowed reads over any `Read + Seek`, shared by every
//! [`FsBackend`](super::FsBackend) so the cap and the window semantics live
//! in one place.

use std::io::{
    BufRead, BufReader, Cursor, Error as IoError, ErrorKind, Read, Result as IoResult, Seek,
    SeekFrom,
};

use crate::runtime::LUA_MEMORY_LIMIT;

/// All plugins share one VM, so a read gets a quarter of its budget. The rest
/// holds the copies a plugin makes of the text and what other plugins keep.
pub const MAX_READ_BYTES: u64 = LUA_MEMORY_LIMIT as u64 / 4;
pub(crate) const READ_LIMIT_ERR: &str = "file exceeds the 134217728-byte read limit";
pub(crate) const NON_UTF8_CONTENT_ERR: &str = "non-utf8 content; use read_bytes";
const TAIL_SCAN_CHUNK: usize = 64 * 1024;

const _: () = assert!(
    MAX_READ_BYTES == 134_217_728,
    "READ_LIMIT_ERR names the cap"
);

/// Lines to read: `offset` is a 1-based line number, a negative one counts
/// back from the last line. `limit` caps the line count; `None` reads to
/// the end.
#[derive(Clone, Debug, PartialEq)]
pub struct LineWindow {
    pub offset: i64,
    pub limit: Option<u64>,
}

impl Default for LineWindow {
    fn default() -> Self {
        Self {
            offset: 1,
            limit: None,
        }
    }
}

/// Bytes to read: `offset` is 0-based, a negative one counts back from the
/// end. `len` caps the byte count; `None` reads to the end.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ByteWindow {
    pub offset: i64,
    pub len: Option<u64>,
}

/// Reads the lines in `window` as UTF-8 from a source of `size` bytes.
pub(crate) fn read_text(
    source: impl Read + Seek,
    size: u64,
    window: &LineWindow,
) -> IoResult<String> {
    read_line_window(source, size, window, MAX_READ_BYTES, TAIL_SCAN_CHUNK)
}

/// Reads the bytes in `window` from a source of `size` bytes.
pub(crate) fn read_binary(
    source: impl Read + Seek,
    size: u64,
    window: &ByteWindow,
) -> IoResult<Vec<u8>> {
    read_byte_window(source, size, window, MAX_READ_BYTES, TAIL_SCAN_CHUNK)
}

fn too_large() -> IoError {
    IoError::new(ErrorKind::FileTooLarge, READ_LIMIT_ERR)
}

fn utf8(bytes: Vec<u8>) -> IoResult<String> {
    String::from_utf8(bytes).map_err(|_| IoError::new(ErrorKind::InvalidData, NON_UTF8_CONTENT_ERR))
}

/// The size is checked first, and again after reading, since files grow and
/// some streams report a size of zero.
fn read_whole(source: impl Read, size: u64, max_bytes: u64) -> IoResult<Vec<u8>> {
    if size > max_bytes {
        return Err(too_large());
    }
    let mut bytes = Vec::with_capacity(size as usize);
    source.take(max_bytes + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max_bytes {
        return Err(too_large());
    }
    Ok(bytes)
}

/// Files in /proc report a size of 0 and files in /sys one page, whatever they
/// hold. So a window counted from the end trusts only a size past one scan
/// chunk. A smaller file is read whole, and counted from the end of that.
fn size_is_reliable(size: u64, tail_chunk: usize) -> bool {
    size > tail_chunk as u64
}

fn read_byte_window(
    mut source: impl Read + Seek,
    size: u64,
    window: &ByteWindow,
    max_bytes: u64,
    tail_chunk: usize,
) -> IoResult<Vec<u8>> {
    if *window == ByteWindow::default() {
        return read_whole(source, size, max_bytes);
    }
    if window.offset < 0 && !size_is_reliable(size, tail_chunk) {
        let mut bytes = read_whole(source, size, max_bytes)?;
        let start = (bytes.len() as u64).saturating_sub(window.offset.unsigned_abs());
        bytes.drain(..start as usize);
        bytes.truncate(window.len.unwrap_or(max_bytes).min(max_bytes) as usize);
        return Ok(bytes);
    }
    let start = match u64::try_from(window.offset) {
        Ok(offset) => offset,
        Err(_) => size.saturating_sub(window.offset.unsigned_abs()),
    };
    source.seek(SeekFrom::Start(start))?;
    let mut bytes = Vec::new();
    source
        .take(window.len.unwrap_or(u64::MAX).min(max_bytes + 1))
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max_bytes {
        return Err(too_large());
    }
    Ok(bytes)
}

/// Byte offset where a {window} counted from the end starts, found by scanning
/// back in `chunk_size` reads. A trailing newline does not open a new line, so
/// the last line of `a\nb\n` is `b\n`. Fails as soon as the window is sure to
/// pass `max_bytes`, instead of scanning a huge file to its start.
fn tail_start(
    source: &mut (impl Read + Seek),
    size: u64,
    window: &LineWindow,
    max_bytes: u64,
    chunk_size: usize,
) -> IoResult<u64> {
    let mut buf = vec![0; chunk_size];
    let mut remaining = window.offset.unsigned_abs();
    // Known once the scan has passed the lines that `limit` leaves out.
    let mut window_end = window
        .limit
        .is_none_or(|limit| limit >= remaining)
        .then_some(size);
    let mut end = size;
    while end > 0 {
        let len = end.min(chunk_size as u64) as usize;
        let pos = end - len as u64;
        source.seek(SeekFrom::Start(pos))?;
        source.read_exact(&mut buf[..len])?;
        let mut chunk = &buf[..len];
        if end == size {
            chunk = chunk.strip_suffix(b"\n").unwrap_or(chunk);
        }
        while let Some(newline) = chunk.iter().rposition(|&b| b == b'\n') {
            remaining -= 1;
            let line_start = pos + newline as u64 + 1;
            if remaining == 0 {
                return Ok(line_start);
            }
            if window.limit == Some(remaining) {
                window_end = Some(line_start);
            }
            chunk = &chunk[..newline];
        }
        if window_end.is_some_and(|window_end| window_end - pos > max_bytes) {
            return Err(too_large());
        }
        end = pos;
    }
    Ok(0)
}

/// Reads up to `limit` lines, failing once the text passes `max_bytes`.
fn read_lines(mut reader: impl BufRead, limit: Option<u64>, max_bytes: u64) -> IoResult<String> {
    let mut out = Vec::new();
    let mut taken = 0u64;
    while limit.is_none_or(|limit| taken < limit) {
        let budget = max_bytes + 1 - out.len() as u64;
        if reader.by_ref().take(budget).read_until(b'\n', &mut out)? == 0 {
            break;
        }
        if out.len() as u64 > max_bytes {
            return Err(too_large());
        }
        taken += 1;
    }
    utf8(out)
}

/// Reads the window of a source whose {size} is exact, from its end.
fn read_tail_lines(
    mut source: impl Read + Seek,
    size: u64,
    window: &LineWindow,
    max_bytes: u64,
    tail_chunk: usize,
) -> IoResult<String> {
    let start = tail_start(&mut source, size, window, max_bytes, tail_chunk)?;
    source.seek(SeekFrom::Start(start))?;
    read_lines(
        BufReader::new(source.take(size - start)),
        window.limit,
        max_bytes,
    )
}

/// Skipped lines do not count toward `max_bytes`, so tailing a huge log works.
/// The exception is a source that reports no size: it may never end, as
/// `/dev/zero` does, so what it skips has the same limit.
fn read_line_window(
    source: impl Read + Seek,
    size: u64,
    window: &LineWindow,
    max_bytes: u64,
    tail_chunk: usize,
) -> IoResult<String> {
    if *window == LineWindow::default() {
        return utf8(read_whole(source, size, max_bytes)?);
    }
    if window.offset < 0 {
        if size_is_reliable(size, tail_chunk) {
            return read_tail_lines(source, size, window, max_bytes, tail_chunk);
        }
        let bytes = read_whole(source, size, max_bytes)?;
        let size = bytes.len() as u64;
        return read_tail_lines(Cursor::new(bytes), size, window, max_bytes, tail_chunk);
    }
    let mut reader = BufReader::new(source);
    let mut skippable = if size == 0 { max_bytes } else { u64::MAX };
    for _ in 1..window.offset {
        let mut line = reader.by_ref().take(skippable.saturating_add(1));
        let skipped = line.skip_until(b'\n')? as u64;
        if skipped == 0 {
            break;
        }
        skippable = skippable.checked_sub(skipped).ok_or_else(too_large)?;
    }
    read_lines(reader, window.limit, max_bytes)
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const TEST_READ_LIMIT: u64 = 4;
    const RUNAWAY_READ_BYTES: usize = 1024 * 1024;
    const RUNAWAY_READ_ERR: &str = "read on after passing the limit";
    const SMALL_TAIL_CHUNK: usize = 4;
    const LINE_SIZED_TAIL_CHUNK: usize = 6;
    const LOG: &str = "alpha\nbravo\ncharlie\ndelta";
    const TAIL_LOG: &str = "line1\nline2\nline3\nline4\n";
    const TAIL_LOG_UNTERMINATED: &str = "line1\nline2\nline3\nline4";

    fn lines(
        content: &[u8],
        offset: i64,
        limit: Option<u64>,
        max_bytes: u64,
        chunk: usize,
    ) -> IoResult<String> {
        let window = LineWindow { offset, limit };
        read_line_window(
            Cursor::new(content),
            content.len() as u64,
            &window,
            max_bytes,
            chunk,
        )
    }

    fn bytes(content: &[u8], offset: i64, len: Option<u64>, max_bytes: u64) -> IoResult<Vec<u8>> {
        let window = ByteWindow { offset, len };
        read_byte_window(
            Cursor::new(content),
            content.len() as u64,
            &window,
            max_bytes,
            SMALL_TAIL_CHUNK,
        )
    }

    #[test_case(1, None, LOG; "whole_file")]
    #[test_case(1, Some(1), "alpha\n"; "first_line")]
    #[test_case(4, None, "delta"; "last_line")]
    #[test_case(2, Some(2), "bravo\ncharlie\n"; "offset_and_limit_read_a_window")]
    #[test_case(3, Some(10), "charlie\ndelta"; "limit_past_the_end")]
    #[test_case(-2, None, "charlie\ndelta"; "negative_offset_reads_from_the_end")]
    #[test_case(-1, None, "delta"; "negative_one_is_the_last_line")]
    #[test_case(-100, None, LOG; "offset_before_the_start_reads_everything")]
    #[test_case(99, None, ""; "offset_past_the_end_reads_nothing")]
    fn line_window(offset: i64, limit: Option<u64>, expected: &str) {
        let text = lines(
            LOG.as_bytes(),
            offset,
            limit,
            MAX_READ_BYTES,
            TAIL_SCAN_CHUNK,
        )
        .unwrap();
        assert_eq!(text, expected);
    }

    #[test_case(TAIL_LOG, -2, None, SMALL_TAIL_CHUNK, "line3\nline4\n"; "across_chunks_with_trailing_newline")]
    #[test_case(TAIL_LOG_UNTERMINATED, -2, None, SMALL_TAIL_CHUNK, "line3\nline4"; "across_chunks_without_trailing_newline")]
    #[test_case(TAIL_LOG, -3, None, LINE_SIZED_TAIL_CHUNK, "line2\nline3\nline4\n"; "chunks_ending_on_newlines")]
    #[test_case(TAIL_LOG, -10, None, SMALL_TAIL_CHUNK, TAIL_LOG; "more_lines_than_exist")]
    #[test_case(TAIL_LOG_UNTERMINATED, -10, None, SMALL_TAIL_CHUNK, TAIL_LOG_UNTERMINATED; "more_lines_than_exist_unterminated")]
    #[test_case(TAIL_LOG, -3, Some(1), SMALL_TAIL_CHUNK, "line2\n"; "limit_caps_the_tail")]
    #[test_case("\n", -1, None, SMALL_TAIL_CHUNK, "\n"; "lone_newline")]
    #[test_case("", -1, None, SMALL_TAIL_CHUNK, ""; "empty_file")]
    fn tail_line_window(
        content: &str,
        offset: i64,
        limit: Option<u64>,
        chunk: usize,
        expected: &str,
    ) {
        let text = lines(content.as_bytes(), offset, limit, MAX_READ_BYTES, chunk).unwrap();
        assert_eq!(text, expected);
    }

    #[test_case(b"", 1, None; "empty")]
    #[test_case(b"abc", 1, None; "below_limit")]
    #[test_case(b"abcd", 1, None; "at_limit")]
    #[test_case(b"a\nbc", 1, Some(5); "limit_past_the_end_at_limit")]
    #[test_case(b"a\nb\nxyz", 1, Some(2); "window_at_limit")]
    #[test_case(b"xyzzy\na\nbc", 2, None; "skipped_lines_do_not_count")]
    #[test_case(b"xyzzy\na\nbc", -2, None; "tail_at_limit")]
    #[test_case(b"xyz\na long last line", -2, Some(1); "lines_after_the_window_do_not_count")]
    fn line_window_within_the_cap(content: &[u8], offset: i64, limit: Option<u64>) {
        assert!(lines(content, offset, limit, TEST_READ_LIMIT, SMALL_TAIL_CHUNK).is_ok());
    }

    #[test_case(b"abcde", 1, None; "whole_file")]
    #[test_case(b"ab\ncde", 1, Some(2); "line_window")]
    #[test_case(b"x\nabcde", -1, None; "tail")]
    fn line_window_over_the_cap(content: &[u8], offset: i64, limit: Option<u64>) {
        let err = lines(content, offset, limit, TEST_READ_LIMIT, SMALL_TAIL_CHUNK).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::FileTooLarge);
        assert_eq!(err.to_string(), READ_LIMIT_ERR);
    }

    /// Counts the bytes read, so a test can tell how far a scan went.
    struct Counting<'a> {
        source: Cursor<&'a [u8]>,
        read: usize,
    }

    impl Read for Counting<'_> {
        fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
            let len = self.source.read(buf)?;
            self.read += len;
            Ok(len)
        }
    }

    impl Seek for Counting<'_> {
        fn seek(&mut self, pos: SeekFrom) -> IoResult<u64> {
            self.source.seek(pos)
        }
    }

    // Each window needs two chunks to pass the limit, and one for the lines
    // that `limit` leaves out.
    #[test_case("", -1, None, 2; "last_line")]
    #[test_case("", -1, Some(1), 2; "limit_as_long_as_the_tail")]
    #[test_case("", -5, Some(9), 2; "limit_past_the_tail")]
    #[test_case("\nb\nc\n", -3, Some(1), 3; "limit_leaves_out_the_last_lines")]
    fn tail_scan_stops_once_the_window_passes_the_cap(
        last_lines: &str,
        offset: i64,
        limit: Option<u64>,
        chunks: usize,
    ) {
        let content = format!("{}{last_lines}", "x".repeat(1000));
        let mut source = Counting {
            source: Cursor::new(content.as_bytes()),
            read: 0,
        };
        let err = read_line_window(
            &mut source,
            content.len() as u64,
            &LineWindow { offset, limit },
            TEST_READ_LIMIT,
            SMALL_TAIL_CHUNK,
        )
        .unwrap_err();
        assert_eq!(err.to_string(), READ_LIMIT_ERR);
        assert_eq!(source.read, chunks * SMALL_TAIL_CHUNK);
    }

    #[test_case(0; "proc_reports_nothing")]
    #[test_case(4096; "sys_reports_a_page")]
    fn tail_of_a_source_that_misreports_its_size(size: u64) {
        let window = LineWindow {
            offset: -2,
            limit: Some(1),
        };
        assert_eq!(
            read_text(Cursor::new(LOG), size, &window).unwrap(),
            "charlie\n"
        );
        let window = ByteWindow {
            offset: -5,
            len: Some(2),
        };
        assert_eq!(read_binary(Cursor::new(LOG), size, &window).unwrap(), b"de");
    }

    /// Zeros without end and without a size, like `/dev/zero`. Fails once it
    /// has served far more than any limit here, so a runaway read ends.
    struct Endless {
        served: usize,
    }

    impl Read for Endless {
        fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
            if self.served > RUNAWAY_READ_BYTES {
                return Err(IoError::other(RUNAWAY_READ_ERR));
            }
            buf.fill(0);
            self.served += buf.len();
            Ok(buf.len())
        }
    }

    impl Seek for Endless {
        fn seek(&mut self, _: SeekFrom) -> IoResult<u64> {
            Ok(0)
        }
    }

    #[test]
    fn skipping_lines_of_an_endless_source_stops_at_the_cap() {
        let window = LineWindow {
            offset: 2,
            limit: Some(1),
        };
        let source = Endless { served: 0 };
        let err =
            read_line_window(source, 0, &window, TEST_READ_LIMIT, SMALL_TAIL_CHUNK).unwrap_err();
        assert_eq!(err.to_string(), READ_LIMIT_ERR);
    }

    #[test_case(b"ab\ncd", 2, "cd"; "skip_below_the_cap")]
    #[test_case(b"a\nb\ncd\n", 3, "cd\n"; "skip_at_the_cap")]
    #[test_case(b"ab\n", 9, ""; "offset_past_the_end")]
    fn source_without_a_size_skips_up_to_the_cap(content: &[u8], offset: i64, expected: &str) {
        let window = LineWindow {
            offset,
            limit: None,
        };
        let source = Cursor::new(content);
        let text = read_line_window(source, 0, &window, TEST_READ_LIMIT, SMALL_TAIL_CHUNK).unwrap();
        assert_eq!(text, expected);
    }

    #[test_case(1, None; "whole_file")]
    #[test_case(2, None; "line_window")]
    fn non_utf8_text_is_an_error(offset: i64, limit: Option<u64>) {
        let err = lines(
            b"alpha\n\xff\n",
            offset,
            limit,
            MAX_READ_BYTES,
            TAIL_SCAN_CHUNK,
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert_eq!(err.to_string(), NON_UTF8_CONTENT_ERR);
    }

    const BYTE_CONTENT: &[u8] = b"0123456789";

    #[test_case(0, None, b"0123456789"; "whole_file")]
    #[test_case(0, Some(1), b"0"; "first_byte")]
    #[test_case(2, Some(3), b"234"; "offset_and_len_read_a_window")]
    #[test_case(-3, None, b"789"; "negative_offset_reads_from_the_end")]
    #[test_case(-100, None, b"0123456789"; "offset_before_the_start_reads_everything")]
    #[test_case(8, Some(10), b"89"; "len_past_the_end")]
    #[test_case(20, None, b""; "offset_past_the_end_reads_nothing")]
    fn byte_window(offset: i64, len: Option<u64>, expected: &[u8]) {
        assert_eq!(
            bytes(BYTE_CONTENT, offset, len, MAX_READ_BYTES).unwrap(),
            expected
        );
    }

    const CAPPED_CONTENT: &[u8] = b"abcdefgh";

    #[test_case(b"abcd", 0, None; "whole_file_at_limit")]
    #[test_case(CAPPED_CONTENT, 0, Some(4); "window_at_limit")]
    #[test_case(CAPPED_CONTENT, -4, None; "tail_at_limit")]
    fn byte_window_within_the_cap(content: &[u8], offset: i64, len: Option<u64>) {
        assert!(bytes(content, offset, len, TEST_READ_LIMIT).is_ok());
    }

    #[test_case(0, None; "whole_file")]
    #[test_case(0, Some(5); "window")]
    #[test_case(-5, None; "tail")]
    fn byte_window_over_the_cap(offset: i64, len: Option<u64>) {
        let err = bytes(CAPPED_CONTENT, offset, len, TEST_READ_LIMIT).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::FileTooLarge);
        assert_eq!(err.to_string(), READ_LIMIT_ERR);
    }

    #[test]
    fn whole_read_checks_the_size_after_reading() {
        let err = read_whole(Cursor::new(b"abcdefgh"), 0, TEST_READ_LIMIT).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::FileTooLarge);
    }
}
