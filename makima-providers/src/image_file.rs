//! Image files a user attaches by path, from the TUI or the headless CLI.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::types::{ImageMediaType, ImageSource};

pub const MAX_IMAGE_BYTES: usize = 20 * 1024 * 1024;
const MAX_IMAGE_SIZE_LABEL: &str = "20MB";

const IMAGE_EXTENSIONS: &[(&str, ImageMediaType)] = &[
    ("png", ImageMediaType::Png),
    ("jpg", ImageMediaType::Jpeg),
    ("jpeg", ImageMediaType::Jpeg),
    ("gif", ImageMediaType::Gif),
    ("webp", ImageMediaType::Webp),
];

pub fn size_limit_error(subject: &str) -> String {
    format!("{subject} exceeds {MAX_IMAGE_SIZE_LABEL} limit")
}

pub fn media_type_for(path: &Path) -> Option<ImageMediaType> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    IMAGE_EXTENSIONS
        .iter()
        .find(|(e, _)| *e == ext)
        .map(|&(_, mt)| mt)
}

pub fn load_file_image(path: &Path, media_type: ImageMediaType) -> Result<ImageSource, String> {
    let bytes = fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    if bytes.len() > MAX_IMAGE_BYTES {
        return Err(size_limit_error("Image file"));
    }
    Ok(ImageSource::new(
        media_type,
        Arc::from(STANDARD.encode(&bytes)),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_file_image_nonexistent() {
        let err = load_file_image(Path::new("/nonexistent/image.png"), ImageMediaType::Png);
        assert!(err.is_err());
    }

    #[test]
    fn load_file_image_valid() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("test.png");
        fs::write(&path, b"fake png data").unwrap();
        let source = load_file_image(&path, ImageMediaType::Png).unwrap();
        assert_eq!(source.media_type, ImageMediaType::Png);
        assert!(!source.data.is_empty());
    }
}
