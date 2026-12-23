//! What an ACP prompt carries, as command content and images.

use agent_client_protocol_schema::ContentBlock;
use agent_client_protocol_schema::EmbeddedResourceResource;
use agent_client_protocol_schema::Error as AcpError;
use agent_client_protocol_schema::ImageContent;
use agent_client_protocol_schema::TextContent;
use makima_agent::ImageMediaType;
use makima_agent::ImageSource;
use makima_commands::CommandAttachment;
use makima_commands::CommandContent;
use std::sync::Arc;

use super::json_str;

pub(super) const UNSUPPORTED_CONTENT_BLOCK: &str = "unsupported content block in command prompt";

pub(super) fn extract_prompt_content(blocks: &[ContentBlock]) -> Result<CommandContent, AcpError> {
    let mut text = String::new();
    let mut attachments = Vec::new();

    for block in blocks {
        match block {
            ContentBlock::Text(TextContent { text: part, .. }) => append(&mut text, part),
            ContentBlock::Image(ImageContent {
                data, mime_type, ..
            }) => attachments.push(CommandAttachment {
                media_type: Arc::from(image_media_type(mime_type).mime()),
                data: Arc::from(data.as_str()),
            }),
            ContentBlock::Resource(res) => match &res.resource {
                EmbeddedResourceResource::TextResourceContents(resource) => {
                    append(
                        &mut text,
                        &format!("--- {} ---\\n{}", resource.uri, resource.text),
                    );
                }
                EmbeddedResourceResource::BlobResourceContents(_) | _ => {
                    return Err(
                        AcpError::invalid_params().data(json_str(&UNSUPPORTED_CONTENT_BLOCK))
                    );
                }
            },
            ContentBlock::ResourceLink(resource) => {
                append(&mut text, &format!("[Resource: {}]", resource.uri));
            }
            ContentBlock::Audio(_) => {
                return Err(AcpError::invalid_params().data(json_str(&UNSUPPORTED_CONTENT_BLOCK)));
            }
            _ => return Err(AcpError::invalid_params().data(json_str(&UNSUPPORTED_CONTENT_BLOCK))),
        }
    }

    Ok(CommandContent {
        text: Arc::from(text),
        attachments: Arc::from(attachments),
    })
}

pub(super) fn append(text: &mut String, part: &str) {
    if !text.is_empty() {
        text.push('\n');
    }
    text.push_str(part);
}

/// Clients label images loosely, so a type makima does not know is sent as JPEG.
fn image_media_type(mime_type: &str) -> ImageMediaType {
    ImageMediaType::from_mime(mime_type).unwrap_or(ImageMediaType::Jpeg)
}

pub(super) fn attachment_images(attachments: &[CommandAttachment]) -> Vec<ImageSource> {
    attachments
        .iter()
        .map(|attachment| {
            ImageSource::new(
                image_media_type(&attachment.media_type),
                Arc::clone(&attachment.data),
            )
        })
        .collect()
}
