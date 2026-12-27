//! Image files a user attaches by path, from the TUI or the headless CLI.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::types::{ImageMediaType, ImageSource};

pub const MAX_IMAGE_BYTES: usize = 20 * 1024 * 1024;
const MAX_IMAGE_SIZE_LABEL: &str = "20MB";
/// Images as large as [`MAX_IMAGE_BYTES`] that fit into one message.
const MAX_LARGE_IMAGES: usize = 4;
/// Of all images of one message together, in base64. Its text and they cross to
/// the process that runs the agent as one line, whose length is limited.
const MAX_ATTACHED_BASE64: usize = MAX_LARGE_IMAGES * 4 * MAX_IMAGE_BYTES.div_ceil(3);
pub const ATTACHED_LIMIT_ERROR: &str = "the images of one message exceed 80MB together";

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

/// Whether {image} still goes into a message that has {attached}.
pub fn has_room_for(attached: &[ImageSource], image: &ImageSource) -> bool {
    let images = attached.iter().chain([image]);
    images.map(|image| image.data.len()).sum::<usize>() <= MAX_ATTACHED_BASE64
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
    fn the_images_of_one_message_are_limited_together() {
        let largest = STANDARD.encode(vec![0u8; MAX_IMAGE_BYTES]);
        let largest = ImageSource::new(ImageMediaType::Png, Arc::from(largest));
        let mut attached = vec![largest.clone(); MAX_LARGE_IMAGES - 1];
        assert!(has_room_for(&attached, &largest));
        attached.push(largest);
        let small = ImageSource::new(ImageMediaType::Png, Arc::from("eA=="));
        assert!(!has_room_for(&attached, &small));
    }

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
