use std::fmt;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use makima_agent::{ImageMediaType, ImageSource};
use makima_commands::CommandAttachment;
use makima_providers::image_file::{MAX_IMAGE_BYTES, size_limit_error};
use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, de};

const DATA_EMPTY_ERR: &str = "image 'data' is empty";
const LIST_EXPECTED: &str = "a list of images";

/// `{ media_type = "image/png", data = <base64> }`: an image crosses the Lua
/// boundary as data only, so no caller can name a file to read.
#[derive(Deserialize, Serialize)]
pub(crate) struct LuaImage {
    media_type: String,
    data: String,
}

impl LuaImage {
    pub(crate) fn into_source(self) -> Result<ImageSource, String> {
        let media_type = ImageMediaType::from_mime(&self.media_type).ok_or_else(|| {
            let supported: Vec<&str> = ImageMediaType::ALL.iter().map(|m| m.mime()).collect();
            format!(
                "unsupported image media_type '{}' ({})",
                self.media_type,
                supported.join(", ")
            )
        })?;
        // Bad base64 would land in history and fail every later request;
        // validate once at the boundary.
        if self.data.is_empty() {
            return Err(DATA_EMPTY_ERR.to_owned());
        }
        BASE64
            .decode(self.data.as_bytes())
            .map_err(|e| format!("image 'data' is not valid base64: {e}"))?;
        Ok(ImageSource::new(media_type, Arc::from(self.data)))
    }
}

/// The images of a message. A table that is no list decodes as an empty one,
/// so a single image without the list around it would be left out unnoticed.
#[derive(Default)]
pub(crate) struct LuaImages(Vec<LuaImage>);

impl LuaImages {
    /// Takes images as large as the ones a user attaches.
    pub(crate) fn into_sources(self) -> Result<Vec<ImageSource>, String> {
        self.0
            .into_iter()
            .map(|image| {
                let base64 = image.data.trim_end_matches('=').len();
                if base64 * 3 / 4 > MAX_IMAGE_BYTES {
                    return Err(size_limit_error("image"));
                }
                image.into_source()
            })
            .collect()
    }
}

impl<'de> Deserialize<'de> for LuaImages {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(LuaImagesVisitor)
    }
}

struct LuaImagesVisitor;

impl<'de> Visitor<'de> for LuaImagesVisitor {
    type Value = LuaImages;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(LIST_EXPECTED)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut images = Vec::new();
        while let Some(image) = seq.next_element()? {
            images.push(image);
        }
        Ok(LuaImages(images))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        match map.next_key::<String>()? {
            None => Ok(LuaImages::default()),
            Some(_) => Err(de::Error::invalid_type(de::Unexpected::Map, &self)),
        }
    }
}

impl From<&CommandAttachment> for LuaImage {
    fn from(attachment: &CommandAttachment) -> Self {
        Self {
            media_type: attachment.media_type.to_string(),
            data: attachment.data.to_string(),
        }
    }
}
