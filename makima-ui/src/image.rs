use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use base64::Engine;
use image::{ImageBuffer, RgbaImage};
use makima_agent::{ImageMediaType, ImageSource};
pub(crate) use makima_providers::image_file::{
    ATTACHED_LIMIT_ERROR, MAX_IMAGE_BYTES, has_room_for, load_file_image, media_type_for,
    size_limit_error,
};

const MAX_CLIPBOARD_PIXELS: usize = 8_000_000;
/// Stands in for `#`, which `shell_words` reads as the start of a comment. No
/// path contains it.
const HASH_PLACEHOLDER: &str = "\0";

/// Reads `text` as one shell word, since terminals quote a dropped path in
/// different ways. Unless that names a file, `text` is taken as a raw path.
pub(crate) fn try_parse_image_path(text: &str) -> Option<(PathBuf, ImageMediaType)> {
    let text = text.trim();
    shell_word(text)
        .and_then(|word| image_path(&word))
        .filter(|(path, _)| path.is_file())
        .or_else(|| image_path(&text.trim_matches('\'').replace("\\ ", " ")))
}

/// The images whose paths `text` lists. `None` if it says anything else.
pub(crate) fn listed_images(text: &str) -> Option<Vec<(PathBuf, ImageMediaType)>> {
    let lines = text.lines().filter(|line| !line.trim().is_empty());
    let images: Vec<_> = lines.map(try_parse_image_path).collect::<Option<_>>()?;
    (!images.is_empty()).then_some(images)
}

fn shell_word(text: &str) -> Option<String> {
    // Backslash is the path separator on Windows, not an escape.
    if cfg!(windows) {
        return None;
    }
    let text = text.replace('#', HASH_PLACEHOLDER);
    let [word] = shell_words::split(&text).ok()?.try_into().ok()?;
    Some(word.replace(HASH_PLACEHOLDER, "#"))
}

fn image_path(text: &str) -> Option<(PathBuf, ImageMediaType)> {
    let (path_str, was_file_uri) = match text.strip_prefix("file://") {
        Some(rest) => (rest, true),
        None => (text, false),
    };
    if path_str.contains("://") {
        return None;
    }
    let is_absolute =
        path_str.starts_with('/') || (cfg!(windows) && path_str.get(1..3) == Some(":\\"));
    if !was_file_uri && !is_absolute && !path_str.starts_with("~/") {
        return None;
    }
    let path = if let Some(rest) = path_str.strip_prefix("~/") {
        makima_storage::paths::home()?.join(rest)
    } else {
        PathBuf::from(path_str)
    };
    let media_type = media_type_for(&path)?;
    Some((path, media_type))
}

pub(crate) fn load_clipboard_image() -> Result<ImageSource, String> {
    let mut cb = arboard::Clipboard::new().map_err(|e| e.to_string())?;
    let img = cb.get_image().map_err(|e| e.to_string())?;
    let pixels = img
        .width
        .checked_mul(img.height)
        .ok_or_else(|| format!("Image dimensions overflow ({}x{})", img.width, img.height))?;
    if pixels > MAX_CLIPBOARD_PIXELS {
        return Err(format!("Image too large ({}x{})", img.width, img.height));
    }
    let png_bytes = encode_rgba_to_png(img.width as u32, img.height as u32, &img.bytes)?;
    if png_bytes.len() > MAX_IMAGE_BYTES {
        return Err(size_limit_error("Encoded image"));
    }
    let b64 = base64::engine::general_purpose::STANDARD.encode(&png_bytes);
    Ok(ImageSource::new(ImageMediaType::Png, Arc::from(b64)))
}

fn encode_rgba_to_png(width: u32, height: u32, rgba: &[u8]) -> Result<Vec<u8>, String> {
    let img: RgbaImage =
        ImageBuffer::from_raw(width, height, rgba.to_vec()).ok_or("Invalid image dimensions")?;
    let mut buf = Vec::new();
    img.write_to(&mut io::Cursor::new(&mut buf), image::ImageFormat::Png)
        .map_err(|e| e.to_string())?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use tempfile::tempdir;
    use test_case::test_case;

    #[test_case("file:///home/user/photo.png",      "/home/user/photo.png",  ImageMediaType::Png  ; "file_uri_png")]
    #[test_case("file:///home/user/photo.jpg",      "/home/user/photo.jpg",  ImageMediaType::Jpeg ; "file_uri_jpg")]
    #[test_case("file:///home/user/photo.jpeg",     "/home/user/photo.jpeg", ImageMediaType::Jpeg ; "file_uri_jpeg")]
    #[test_case("file:///home/user/photo.gif",       "/home/user/photo.gif",  ImageMediaType::Gif  ; "file_uri_gif")]
    #[test_case("file:///home/user/photo.webp",      "/home/user/photo.webp", ImageMediaType::Webp ; "file_uri_webp")]
    #[test_case("/home/user/photo.png",              "/home/user/photo.png",  ImageMediaType::Png  ; "absolute_path")]
    #[test_case("  /home/user/photo.jpg\n",          "/home/user/photo.jpg",  ImageMediaType::Jpeg ; "trimmed_whitespace")]
    #[test_case("'/home/user/photo.png'",            "/home/user/photo.png",  ImageMediaType::Png  ; "single_quoted")]
    #[test_case("/home/user/my\\ photo.png",         "/home/user/my photo.png", ImageMediaType::Png ; "escaped_space")]
    fn try_parse_image_path_valid(
        input: &str,
        expected_path: &str,
        expected_media: ImageMediaType,
    ) {
        let (path, media) = try_parse_image_path(input).expect("should parse");
        assert_eq!(path.to_str().unwrap(), expected_path);
        assert_eq!(media, expected_media);
    }

    #[cfg_attr(unix, test_case("{dir}/image\\ \\(14\\).png", "image (14).png" ; "escaped_parens"))]
    #[cfg_attr(unix, test_case("{dir}/a\\&b\\'c.png", "a&b'c.png" ; "escaped_metachars"))]
    #[cfg_attr(unix, test_case("'{dir}/it'\\''s (1).png'", "it's (1).png" ; "single_quoted_with_quote"))]
    #[cfg_attr(unix, test_case("\"{dir}/image (14).png\"", "image (14).png" ; "double_quoted"))]
    #[cfg_attr(unix, test_case("\"{dir}/shot #1.png\"", "shot #1.png" ; "double_quoted_hash"))]
    #[cfg_attr(unix, test_case("file://{dir}/image\\ \\(14\\).png", "image (14).png" ; "file_uri_escaped"))]
    #[cfg_attr(unix, test_case("{dir}/a\\b.png", "a\\b.png" ; "raw_backslash"))]
    #[test_case("{dir}/image (14).png", "image (14).png" ; "raw_parens")]
    #[test_case("{dir}/it's.png", "it's.png" ; "raw_quote")]
    #[test_case("{dir}/shot #1.png", "shot #1.png" ; "raw_hash")]
    #[test_case("file://{dir}/image (14).png", "image (14).png" ; "file_uri_raw")]
    fn try_parse_image_path_existing_file(dropped: &str, file_name: &str) {
        let dir = tempdir().unwrap();
        let file = dir.path().join(file_name);
        fs::write(&file, b"").unwrap();
        let dropped = dropped.replace("{dir}", dir.path().to_str().unwrap());
        let (path, media) = try_parse_image_path(&dropped).expect("should parse");
        assert_eq!(path, file);
        assert_eq!(media, ImageMediaType::Png);
    }

    #[test]
    fn try_parse_image_path_ignores_existing_file_before_hash() {
        let dir = tempdir().unwrap();
        let file = dir.path().join("a.png");
        fs::write(&file, b"").unwrap();
        let text = format!("{} # comment", file.display());
        assert!(try_parse_image_path(&text).is_none());
    }

    #[test_case("/a/one.png\n\n/a/two.jpg\n", Some(2) ; "paths")]
    #[test_case("/a/one.png\nis what I mean", None ; "a_path_and_words")]
    #[test_case("\n", None ; "nothing")]
    fn only_paths_are_taken_for_images(text: &str, expected: Option<usize>) {
        assert_eq!(listed_images(text).map(|images| images.len()), expected);
    }

    #[test_case("~/Pictures/photo.jpg", "Pictures/photo.jpg" ; "plain")]
    #[test_case("~/my photo.jpg",       "my photo.jpg"       ; "raw_space")]
    fn try_parse_image_path_tilde(input: &str, expected_in_home: &str) {
        let (path, media) = try_parse_image_path(input).expect("should parse");
        let home = makima_storage::paths::home().unwrap();
        assert_eq!(path, home.join(expected_in_home));
        assert_eq!(media, ImageMediaType::Jpeg);
    }

    #[test_case("hello world"            ; "plain_text")]
    #[test_case("/home/user/readme.txt"  ; "non_image_ext")]
    #[test_case("/home/user/noext"       ; "no_extension")]
    #[test_case("https://example.com/a.png" ; "https_url")]
    #[test_case("relative.png"           ; "relative_path")]
    #[test_case("look at /home/user/photo.png" ; "embedded_path")]
    fn try_parse_image_path_none(input: &str) {
        assert!(try_parse_image_path(input).is_none());
    }
}
