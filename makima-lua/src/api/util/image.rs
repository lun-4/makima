use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use makima_agent::{ImageMediaType, ImageSource};
use serde::Deserialize;

const DATA_EMPTY_ERR: &str = "image 'data' is empty";

/// `{ media_type = "image/png", data = <base64> }`: an image crosses the Lua
/// boundary as data only, so no caller can name a file to read.
#[derive(Deserialize)]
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
