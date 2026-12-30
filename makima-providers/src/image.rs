//! Wire safety for image blocks. Providers cap pixel dimensions and payload
//! size, and check the media type we declare against the magic bytes we send.
//! An image that trips any of that poisons the whole session, since it stays
//! in history and every later request fails on it again. Images come in from
//! all over (paste, file attach, tool results, ACP, SDK) and none of those
//! places knows the model, so the check lives where they all meet:
//! [`crate::adapt_images_for_model`].

use std::io::Cursor;
use std::sync::{Arc, Mutex, OnceLock};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use futures::future::join_all;
use image::imageops::{self, FilterType};
use image::metadata::Orientation;
use image::{
    DynamicImage, ImageDecoder, ImageFormat, ImageReader, ImageResult, RgbImage, Rgba, RgbaImage,
};
use makima_domain::LockExt;
use serde::Serialize;
use tracing::{debug, warn};

use crate::types::{ImageMediaType, ImageSource};

/// The strictest providers reject larger images as soon as a request carries
/// many, and downscale past this server side anyway.
const DEFAULT_MAX_EDGE: u32 = 1568;
/// The strictest providers reject images over 5MB base64, and 3MB of raw bytes
/// encodes to roughly 4MB.
const DEFAULT_MAX_BYTES: usize = 3 * 1024 * 1024;
const DEFAULT_MAX_IMAGES: usize = 100;
/// Decode-bomb guard: a tiny header can declare gigabytes of RGBA. No declared
/// limit moves it.
pub const MAX_PIXELS: u64 = 50_000_000;
/// How much base64 a header probe may look at. Every format a provider takes
/// puts its dimensions in the first bytes, so this only has to cover what can
/// sit in front of them: a JPEG carrying an EXIF thumbnail is the fat case, and
/// the standard caps that block at 64KB.
const HEADER_PREFIX: usize = 192 * 1024;
/// Base64 turns four characters into three bytes, so a prefix that ends mid
/// group would decode to nothing usable.
const BASE64_GROUP: usize = 4;
/// How often the long edge may halve before an image is given up on.
const LOSSY_ATTEMPTS: u32 = 4;
/// How many sets of limits an image remembers a verdict for. A session moves
/// between a few models, and a verdict can hold another copy of the image.
const MAX_VERDICTS: usize = 4;
/// Images prepared at the same time, and the pixels they have together. Scaling
/// a 4K screenshot takes about 130 MB, so a batch stays below what one image of
/// [`MAX_PIXELS`] takes on its own.
const BATCH_IMAGES: usize = 3;
const BATCH_PIXELS: u64 = 17_000_000;

/// What one model takes in a request. The default is what every model gets
/// that declares nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ImageLimits {
    /// Longest side of an image, in pixels.
    pub max_image_edge: u32,
    /// Size of an image, in bytes before base64.
    pub max_image_bytes: usize,
    pub max_images: usize,
    /// Size of all images in a request together, in base64 as they are sent.
    /// `None` when only the other limits hold.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_request_image_bytes: Option<usize>,
}

impl Default for ImageLimits {
    fn default() -> Self {
        Self {
            max_image_edge: DEFAULT_MAX_EDGE,
            max_image_bytes: DEFAULT_MAX_BYTES,
            max_images: DEFAULT_MAX_IMAGES,
            max_request_image_bytes: None,
        }
    }
}

impl ImageLimits {
    fn request_takes(&self, bytes: usize) -> bool {
        self.max_request_image_bytes.is_none_or(|max| bytes <= max)
    }
}

/// The limits an image meets on its own. Models that differ only in how many
/// images they take share a verdict.
#[derive(PartialEq, Eq)]
struct Bounds {
    edge: u32,
    bytes: usize,
}

impl From<&ImageLimits> for Bounds {
    fn from(limits: &ImageLimits) -> Self {
        Self {
            edge: limits.max_image_edge,
            bytes: limits.max_image_bytes,
        }
    }
}

/// What is known about a payload. It rides with the payload, so every clone
/// shares it, and it dies with the pixels instead of outliving them in a side
/// table.
#[derive(Default)]
pub(crate) struct Findings {
    size: OnceLock<Option<(u32, u32)>>,
    /// Oldest first.
    verdicts: Mutex<Vec<(Bounds, Fix)>>,
}

impl Findings {
    fn verdict(&self, bounds: &Bounds) -> Option<Fix> {
        let verdicts = self.verdicts.lock_unpoisoned();
        let (_, fix) = verdicts.iter().find(|(known, _)| known == bounds)?;
        Some(fix.clone())
    }

    /// A concurrent request may have settled it first. Either verdict is sound,
    /// and taking the winner keeps what a request sends stable across turns.
    fn settle(&self, bounds: Bounds, fix: Fix) -> Fix {
        let mut verdicts = self.verdicts.lock_unpoisoned();
        if let Some((_, winner)) = verdicts.iter().find(|(known, _)| *known == bounds) {
            return winner.clone();
        }
        if verdicts.len() == MAX_VERDICTS {
            verdicts.remove(0);
        }
        verdicts.push((bounds, fix.clone()));
        fix
    }
}

#[derive(Clone)]
pub(crate) enum Fix {
    /// Already wire-safe.
    Keep,
    Replace(ImageSource),
    /// Undecodable here, so no provider will take it either.
    Drop,
}

/// The formats a provider will take. Anything else has to be transcoded,
/// however well it decodes here.
fn media_type(format: ImageFormat) -> Option<ImageMediaType> {
    Some(match format {
        ImageFormat::Png => ImageMediaType::Png,
        ImageFormat::Jpeg => ImageMediaType::Jpeg,
        ImageFormat::Gif => ImageMediaType::Gif,
        ImageFormat::WebP => ImageMediaType::Webp,
        _ => return None,
    })
}

/// Approximate: padding makes it off by at most two bytes, which no limit
/// here is tight enough to care about.
fn raw_len(base64_len: usize) -> usize {
    base64_len / 4 * 3
}

fn probe(bytes: &[u8]) -> Result<(ImageFormat, u32, u32), String> {
    let format = image::guess_format(bytes).map_err(|_| "unrecognized image format".to_owned())?;
    let (width, height) = ImageReader::with_format(Cursor::new(bytes), format)
        .into_dimensions()
        .map_err(|e| format!("cannot read image header: {e}"))?;
    Ok((format, width, height))
}

fn decode_base64(data: &[u8]) -> Result<Vec<u8>, String> {
    STANDARD
        .decode(data)
        .map_err(|e| format!("bad base64: {e}"))
}

/// Dimensions off a bounded prefix, so the common case, an image that is
/// already wire-safe, never decodes megabytes it then throws away. `None`
/// means the prefix was not enough to tell, which some payloads make
/// legitimate (a header past the cut, a format whose reader wants more), and
/// the caller falls back to the whole payload rather than rejecting the image.
/// Bytes rather than `str` slicing: a payload that is not even ASCII must come
/// out as bad base64, not a panic on a char boundary.
fn probe_prefix(data: &str) -> Option<(ImageFormat, u32, u32)> {
    let end = data.len().min(HEADER_PREFIX) / BASE64_GROUP * BASE64_GROUP;
    probe(&decode_base64(&data.as_bytes()[..end]).ok()?).ok()
}

/// Width and height in pixels, `None` when the header cannot be read. Decodes a
/// bounded prefix, once per payload.
fn size(source: &ImageSource) -> Option<(u32, u32)> {
    *source
        .findings
        .size
        .get_or_init(|| probe_prefix(&source.data).map(|(_, width, height)| (width, height)))
}

/// The longest side in pixels, 0 when the header cannot be read.
pub(crate) fn longest_side(source: &ImageSource) -> u32 {
    size(source).map_or(0, |(width, height)| width.max(height))
}

/// Re-encode attempts, least destructive first: lossless at full `edge`, then
/// lossy at full `edge`, then halvings of it. Shrinking before trying the
/// cheaper encoder would cost a screenshot half its resolution when JPEG alone
/// would have fit it. A photo skips the lossless attempt, where PNG is both
/// slower and larger than the payload that was already too big.
fn plan(decoded: ImageFormat, edge: u32) -> impl Iterator<Item = (ImageMediaType, u32)> {
    let lossless = (decoded != ImageFormat::Jpeg).then_some((ImageMediaType::Png, edge));
    let lossy = (0..LOSSY_ATTEMPTS).map(move |halvings| (ImageMediaType::Jpeg, edge >> halvings));
    lossless.into_iter().chain(lossy)
}

/// Composes alpha over white. `to_rgb8` alone drops the channel rather than
/// resolving it, which leaves whatever colour sat under a transparent pixel,
/// usually black.
fn flatten(img: &DynamicImage) -> RgbImage {
    if !img.color().has_alpha() {
        return img.to_rgb8();
    }
    let mut canvas = RgbaImage::from_pixel(img.width(), img.height(), Rgba([u8::MAX; 4]));
    imageops::overlay(&mut canvas, img, 0, 0);
    DynamicImage::ImageRgba8(canvas).into_rgb8()
}

/// The label is chosen before the bytes exist, so an output can never be sent
/// under a media type its own magic bytes disagree with.
fn encode(img: &DynamicImage, media: ImageMediaType) -> Result<Vec<u8>, String> {
    let (format, flattened) = match media {
        ImageMediaType::Png => (ImageFormat::Png, None),
        // JPEG carries no alpha channel, and the encoder refuses RGBA outright.
        ImageMediaType::Jpeg => (
            ImageFormat::Jpeg,
            Some(DynamicImage::ImageRgb8(flatten(img))),
        ),
        ImageMediaType::Gif | ImageMediaType::Webp => {
            return Err(format!("no encoder for {}", media.mime()));
        }
    };
    let mut out = Vec::new();
    flattened
        .as_ref()
        .unwrap_or(img)
        .write_to(&mut Cursor::new(&mut out), format)
        .map_err(|e| format!("cannot encode: {e}"))?;
    Ok(out)
}

/// Decode, judge, and if need be shrink and re-encode. Runs off the async
/// executor, so it may take its time.
fn decide(data: Arc<str>, declared: ImageMediaType, bounds: &Bounds) -> Result<Fix, String> {
    let mut decoded = None;
    let (format, width, height) = match probe_prefix(&data) {
        Some(probed) => probed,
        None => {
            let bytes = decode_base64(data.as_bytes())?;
            let probed = probe(&bytes)?;
            decoded = Some(bytes);
            probed
        }
    };
    if u64::from(width) * u64::from(height) > MAX_PIXELS {
        return Err(format!("image too large to decode ({width}x{height})"));
    }
    let longest_side = width.max(height);
    if let Some(detected) = media_type(format)
        && longest_side <= bounds.edge
        && raw_len(data.len()) <= bounds.bytes
    {
        // Providers match the magic bytes against the declared media type and
        // answer a mismatch with the same 400 an oversized image gets. A `.png`
        // that is really a JPEG only needs its label corrected, which costs no
        // pixels at all.
        if detected == declared {
            return Ok(Fix::Keep);
        }
        warn!(
            declared = declared.mime(),
            detected = detected.mime(),
            "relabelled an image whose bytes disagree with its media type"
        );
        return Ok(Fix::Replace(ImageSource::new(detected, data)));
    }
    // Only a repair needs the pixels, and the guard above has already cleared
    // them for decoding.
    let bytes = match decoded {
        Some(bytes) => bytes,
        None => decode_base64(data.as_bytes())?,
    };
    let mut img = decode_upright(&bytes, format).map_err(|e| format!("cannot decode: {e}"))?;

    // Halvings that stay above the image would encode the same pixels again and
    // use up the attempts.
    let idle_halvings = bounds
        .edge
        .checked_div(longest_side)
        .and_then(u32::checked_ilog2)
        .unwrap_or_default();
    for (media, edge) in plan(format, bounds.edge >> idle_halvings) {
        if img.width().max(img.height()) > edge {
            img = img.resize(edge, edge, FilterType::Triangle);
        }
        // The plan is a list of fallbacks, so one encoder refusing these
        // pixels is no reason to give up on the ones after it.
        let encoded = match encode(&img, media) {
            Ok(encoded) => encoded,
            Err(error) => {
                warn!(%error, attempted = media.mime(), "an encoder refused an image");
                continue;
            }
        };
        if encoded.len() <= bounds.bytes {
            debug!(
                declared = declared.mime(),
                rewritten_as = media.mime(),
                original_bytes = raw_len(data.len()),
                rewritten_bytes = encoded.len(),
                width = img.width(),
                height = img.height(),
                "rewrote an image to fit its limits"
            );
            return Ok(Fix::Replace(ImageSource::new(
                media,
                Arc::from(STANDARD.encode(&encoded)),
            )));
        }
    }
    Err(format!(
        "no encoding got the image under {} bytes",
        bounds.bytes
    ))
}

/// The pixels as they are to be seen. What is encoded from them says nothing of
/// how the camera was held.
fn decode_upright(bytes: &[u8], format: ImageFormat) -> ImageResult<DynamicImage> {
    let mut decoder = ImageReader::with_format(Cursor::new(bytes), format).into_decoder()?;
    let orientation = decoder.orientation().unwrap_or(Orientation::NoTransforms);
    let mut img = DynamicImage::from_decoder(decoder)?;
    img.apply_orientation(orientation);
    Ok(img)
}

/// `source` in at most `max_len` base64 characters, as large and as sharp as
/// that allows. `None` when the pixels cannot be read or nothing fits. Decodes
/// and encodes on the calling thread.
pub fn compress_image(source: &ImageSource, max_len: usize) -> Option<ImageSource> {
    let bounds = Bounds {
        edge: u32::MAX,
        bytes: raw_len(max_len),
    };
    match decide(Arc::clone(&source.data), source.media_type, &bounds) {
        Ok(Fix::Keep) => Some(source.clone()),
        Ok(Fix::Replace(compressed)) => Some(compressed),
        Ok(Fix::Drop) => None,
        Err(error) => {
            warn!(%error, media_type = source.media_type.mime(), "cannot compress an image");
            None
        }
    }
}

/// What has to happen to `source` before it can go on the wire to a model with
/// these `limits`. The verdict rides on the image itself, so every clone shares
/// it and history hands it back for free on every later request of this
/// process. It is not persisted with the pixels, so a session reloaded from
/// disk decides once more.
pub(crate) async fn fix_for_wire(source: &ImageSource, limits: &ImageLimits) -> Fix {
    let bounds = Bounds::from(limits);
    if let Some(fix) = source.findings.verdict(&bounds) {
        return fix;
    }
    let source = source.clone();
    // Settled on the thread that decides, so the work is not lost when the
    // request is cancelled meanwhile.
    smol::unblock(move || {
        let declared = source.media_type;
        let fix = decide(Arc::clone(&source.data), declared, &bounds).unwrap_or_else(|error| {
            warn!(
                %error,
                media_type = declared.mime(),
                "dropping an unusable image so the request can still go through"
            );
            Fix::Drop
        });
        source.findings.settle(bounds, fix)
    })
    .await
}

/// The base64 length of `source` once `fix` is applied.
fn sent_len(source: &ImageSource, fix: &Fix) -> usize {
    match fix {
        Fix::Keep => source.data.len(),
        Fix::Replace(fixed) => fixed.data.len(),
        Fix::Drop => 0,
    }
}

/// How many of `total` images leave a request that only has room for the newest
/// `fitting`. Evicting no more than that would change an old message with every
/// new image, and the prompt cache ends at the first change. So up to half of
/// what fits leaves as well: the count with the most factors of two stays the
/// best one in range over several images, and never falls as `total` grows.
fn evicted(total: usize, fitting: usize) -> usize {
    let least = total - fitting;
    (least..=least + fitting / 2)
        .max_by_key(|count| count.trailing_zeros())
        .unwrap_or(least)
}

/// How many of `images` to prepare next at the same time, at least one. An
/// image of unknown size may be the largest there is, so it goes alone.
fn batch_len(images: &[ImageSource]) -> usize {
    let mut pixels = 0;
    images
        .iter()
        .take(BATCH_IMAGES)
        .take_while(|source| {
            pixels += size(source).map_or(MAX_PIXELS, |(width, height)| {
                u64::from(width) * u64::from(height)
            });
            pixels <= BATCH_PIXELS
        })
        .count()
        .max(1)
}

/// What each of `images`, newest first, needs before one request to a model
/// with these `limits` can carry it. The result ends early when the oldest have
/// to leave the request, and past the batch of the first one without room
/// nothing is decoded.
pub(crate) async fn fit_request(images: &[ImageSource], limits: &ImageLimits) -> Vec<Fix> {
    let mut fixes: Vec<Fix> = Vec::new();
    // Counts survivors, not blocks, or an image nobody can read would cost a
    // good one its place.
    let mut kept = 0;
    let mut bytes = 0;
    while fixes.len() < images.len() && kept < limits.max_images {
        let next = &images[fixes.len()..];
        let batch = &next[..batch_len(next).min(limits.max_images - kept)];
        let decided = join_all(batch.iter().map(|source| fix_for_wire(source, limits))).await;
        for (source, fix) in batch.iter().zip(decided) {
            bytes += sent_len(source, &fix);
            if !limits.request_takes(bytes) {
                fixes.truncate(images.len() - evicted(images.len(), fixes.len()));
                return fixes;
            }
            kept += usize::from(!matches!(fix, Fix::Drop));
            fixes.push(fix);
        }
    }
    fixes
}

/// How many of `images`, newest first, [`fit_request`] is expected to keep. An
/// image no request carried yet counts as the most it can be sent as.
pub(crate) fn expected_images(images: &[&ImageSource], limits: &ImageLimits) -> usize {
    let bounds = Bounds::from(limits);
    let most = limits.max_image_bytes.div_ceil(3).saturating_mul(4);
    let mut bytes = 0usize;
    for (fitting, source) in images.iter().take(limits.max_images).enumerate() {
        bytes = bytes.saturating_add(match source.findings.verdict(&bounds) {
            Some(fix) => sent_len(source, &fix),
            None => source.data.len().min(most),
        });
        if !limits.request_takes(bytes) {
            return images.len() - evicted(images.len(), fitting);
        }
    }
    images.len().min(limits.max_images)
}

/// Shared with the [`crate::adapt_images_for_model`] tests next door.
#[cfg(test)]
pub(crate) fn png_base64(width: u32, height: u32) -> String {
    let img = DynamicImage::new_rgb8(width, height);
    STANDARD.encode(encode(&img, ImageMediaType::Png).unwrap())
}

#[cfg(test)]
pub(crate) fn dimensions(source: &ImageSource) -> (u32, u32) {
    let bytes = STANDARD.decode(source.data.as_bytes()).unwrap();
    let (_, width, height) = probe(&bytes).unwrap();
    (width, height)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapt_images_for_model;
    use crate::model::{Model, ModelInfo};
    use crate::model_tiers::ModelTiers;
    use crate::test_util::noise_image;
    use crate::types::{ContentBlock, Message};
    use futures::FutureExt;
    use image::Rgb;
    use std::ops::Range;
    use std::pin::pin;
    use std::thread;
    use std::time::{Duration, Instant};
    use test_case::test_case;

    const NOT_AN_IMAGE: &str = "abc123";
    /// Not base64, and not even ASCII.
    const NOT_TEXT: &str = "€€";
    /// Base64 for less than one group, which decodes to nothing at all.
    const SHORTER_THAN_A_GROUP: &str = "AA";
    /// Incompressible pixels: PNG cannot get this under the byte cap at the
    /// full edge, so the plan has to reach for the lossy encoder.
    const NOISE_HEIGHT: u32 = 800;
    /// A PNG signature and the IHDR chunk behind it, in base64 characters.
    const PNG_HEADER_CHARS: usize = 64;
    /// JPEG puts its quantisation tables in front of the frame header that
    /// carries the dimensions, so a prefix has to clear those too.
    const JPEG_HEADER_CHARS: usize = 4096;

    /// Above and below what a model that declares nothing gets.
    const HIGH_EDGE: u32 = 2576;
    const LOW_EDGE: u32 = 512;
    /// Less than the noise weighs at any edge a test asks for.
    const LIGHT: usize = 200 * 1024;
    /// What every image was held to before a model could declare its limits,
    /// and the sides a JPEG was tried at.
    const FORMER_EDGE: u32 = 1568;
    const FORMER_BYTES: usize = 3 * 1024 * 1024;
    const FORMER_LOSSY_EDGES: [u32; 4] = [FORMER_EDGE, 784, 392, 196];

    fn png(width: u32, height: u32) -> ImageSource {
        ImageSource::new(ImageMediaType::Png, Arc::from(png_base64(width, height)))
    }

    fn edge(max_image_edge: u32) -> ImageLimits {
        ImageLimits {
            max_image_edge,
            ..ImageLimits::default()
        }
    }

    fn bytes(max_image_bytes: usize) -> ImageLimits {
        ImageLimits {
            max_image_bytes,
            ..ImageLimits::default()
        }
    }

    fn noise_png() -> ImageSource {
        let source = noise_image(DEFAULT_MAX_EDGE, NOISE_HEIGHT);
        assert!(
            raw_len(source.data.len()) > DEFAULT_MAX_BYTES,
            "the fixture must not fit"
        );
        source
    }

    fn fix(source: &ImageSource, limits: &ImageLimits) -> Fix {
        smol::block_on(fix_for_wire(source, limits))
    }

    fn rewrite_for(source: &ImageSource, limits: &ImageLimits) -> ImageSource {
        let Fix::Replace(fixed) = fix(source, limits) else {
            panic!("expected a rewrite");
        };
        fixed
    }

    fn rewrite(source: &ImageSource) -> ImageSource {
        rewrite_for(source, &ImageLimits::default())
    }

    #[test_case(3000, 100 ; "wide")]
    #[test_case(100, 3000 ; "tall")]
    #[test_case(2001, 2001 ; "just_over_the_many_image_cap")]
    fn oversized_images_are_shrunk_to_fit(width: u32, height: u32) {
        let (w, h) = dimensions(&rewrite(&png(width, height)));
        assert_eq!(
            w.max(h),
            DEFAULT_MAX_EDGE,
            "the long edge must land on the cap"
        );
        assert_eq!(w > h, width > height, "orientation must survive");
    }

    /// The lossy encoder at the full edge comes before any shrink, or an
    /// image JPEG alone would have fit loses half its resolution for nothing.
    #[test]
    fn a_payload_too_heavy_for_lossless_keeps_its_resolution() {
        let fixed = rewrite(&noise_png());
        assert_eq!(fixed.media_type, ImageMediaType::Jpeg);
        assert_eq!(dimensions(&fixed), (DEFAULT_MAX_EDGE, NOISE_HEIGHT));
    }

    #[test]
    fn images_within_the_limits_are_left_alone() {
        let source = png(DEFAULT_MAX_EDGE, 10);
        assert!(matches!(fix(&source, &ImageLimits::default()), Fix::Keep));
    }

    #[test_case(HIGH_EDGE ; "higher_than_the_default")]
    #[test_case(LOW_EDGE ; "lower_than_the_default")]
    fn a_declared_edge_is_the_size_an_image_is_sent_at(declared: u32) {
        let limits = edge(declared);
        assert!(matches!(fix(&png(declared, 10), &limits), Fix::Keep));
        let (width, _) = dimensions(&rewrite_for(&png(declared + 1, 10), &limits));
        assert_eq!(width, declared);
    }

    #[test]
    fn declared_bytes_decide_what_is_too_heavy() {
        let source = noise_png();
        let raw = raw_len(source.data.len());
        assert!(matches!(fix(&source, &bytes(raw)), Fix::Keep));
        let light = rewrite_for(&source, &bytes(LIGHT));
        assert!(raw_len(light.data.len()) <= LIGHT);
    }

    /// Halving a cap far above the image would encode the same pixels again
    /// and give up on an image that fits at half its size.
    #[test]
    fn an_image_under_a_high_edge_still_shrinks_to_its_bytes() {
        let limits = ImageLimits {
            max_image_edge: u32::MAX,
            max_image_bytes: LIGHT,
            ..ImageLimits::default()
        };
        let light = rewrite_for(&noise_png(), &limits);
        assert!(raw_len(light.data.len()) <= LIGHT);
    }

    #[test]
    fn no_declared_limit_lifts_the_pixel_guard() {
        const SIDE: u16 = 10_000;
        let source = claiming(SIDE, SIDE);
        assert_eq!(dimensions(&source), (SIDE.into(), SIDE.into()));
        assert!(matches!(fix(&source, &edge(u32::MAX)), Fix::Drop));
    }

    /// Extensions lie (a JPEG saved as `.png`), and ACP hands us whatever mime
    /// the client claimed. The bytes are fine, so only the label moves.
    #[test]
    fn a_mislabelled_payload_is_relabelled_rather_than_re_encoded() {
        let pixels = png(32, 32).data;
        let source = ImageSource::new(ImageMediaType::Jpeg, Arc::clone(&pixels));
        let fixed = rewrite(&source);
        assert_eq!(fixed.media_type, ImageMediaType::Png);
        assert!(
            Arc::ptr_eq(&fixed.data, &pixels),
            "the pixels must not be touched"
        );
    }

    #[test_case(NOT_AN_IMAGE ; "not_an_image")]
    #[test_case(NOT_TEXT ; "not_even_text")]
    fn undecodable_payloads_are_dropped(data: &str) {
        let source = ImageSource::new(ImageMediaType::Png, Arc::from(data));
        assert!(matches!(fix(&source, &ImageLimits::default()), Fix::Drop));
    }

    /// Every request walks the whole history, and the copy it carries is a
    /// clone of the one history holds, so a verdict either one reaches has to
    /// be visible to the other or a repair is paid for again on every turn.
    #[test]
    fn a_verdict_is_reached_once_and_shared_with_every_clone() {
        let source = png(DEFAULT_MAX_EDGE + 1, 4);
        let first = rewrite(&source);
        assert!(Arc::ptr_eq(&rewrite(&source).data, &first.data));
        assert!(Arc::ptr_eq(&rewrite(&source.clone()).data, &first.data));
    }

    /// A session that goes back and forth between two models pays for each
    /// size once, and always from the original pixels.
    #[test]
    fn a_verdict_is_kept_for_each_set_of_limits() {
        let source = png(HIGH_EDGE + 1, 4);
        let sent = [LOW_EDGE, HIGH_EDGE].map(|side| rewrite_for(&source, &edge(side)));
        assert_eq!(
            sent.each_ref().map(|image| dimensions(image).0),
            [LOW_EDGE, HIGH_EDGE]
        );
        let again = [LOW_EDGE, HIGH_EDGE].map(|side| rewrite_for(&source, &edge(side)));
        assert!(
            sent.iter()
                .zip(&again)
                .all(|(first, second)| Arc::ptr_eq(&first.data, &second.data))
        );
    }

    /// A GIF names its size in its header, so a tiny file can claim any.
    fn claiming(width: u16, height: u16) -> ImageSource {
        const SCREEN_SIZE: Range<usize> = 6..10;
        let mut gif = file(&gradient(4, 4), ImageFormat::Gif);
        gif[SCREEN_SIZE].copy_from_slice(&[width.to_le_bytes(), height.to_le_bytes()].concat());
        ImageSource::new(ImageMediaType::Gif, Arc::from(STANDARD.encode(gif)))
    }

    #[test_case(claiming(1280, 720) => 3 ; "small_ones_up_to_the_count")]
    #[test_case(claiming(3840, 2160) => 2 ; "two_4k_screenshots")]
    #[test_case(claiming(8000, 6000) => 1 ; "a_huge_one_alone")]
    #[test_case(ImageSource::new(ImageMediaType::Png, NOT_AN_IMAGE.into()) => 1 ; "an_unknown_size_alone")]
    fn images_prepared_at_once(source: ImageSource) -> usize {
        batch_len(&vec![source; BATCH_IMAGES + 1])
    }

    fn settled(source: &ImageSource, limits: &ImageLimits) -> bool {
        source.findings.verdict(&Bounds::from(limits)).is_some()
    }

    /// The first poll starts the whole batch, and nothing polls again before
    /// all of it is done.
    #[test]
    fn a_batch_is_prepared_concurrently() {
        const HANG_GUARD: Duration = Duration::from_secs(30);
        let limits = edge(LOW_EDGE);
        let images = [1, 2, 3].map(|extra| png(LOW_EDGE + extra, 4));
        let mut request = pin!(fit_request(&images, &limits));
        let _ = request.as_mut().now_or_never();
        let started = Instant::now();
        while !images.iter().all(|image| settled(image, &limits)) {
            assert!(started.elapsed() < HANG_GUARD, "an image is not started");
            thread::yield_now();
        }
    }

    #[test]
    fn no_image_past_the_last_one_kept_is_prepared() {
        let limits = ImageLimits {
            max_images: 1,
            ..edge(LOW_EDGE)
        };
        let images = [1, 2, 3].map(|extra| png(LOW_EDGE + extra, 4));
        assert_eq!(smol::block_on(fit_request(&images, &limits)).len(), 1);
        assert_eq!(
            images.each_ref().map(|image| settled(image, &limits)),
            [true, false, false]
        );
    }

    #[test_case(5, 5 => 0 ; "all_fit")]
    #[test_case(5, 0 => 5 ; "not_even_the_newest_fits")]
    #[test_case(5, 1 => 4 ; "the_newest_stays")]
    #[test_case(9, 8 => 4 ; "half_of_what_fits_leaves_at_most")]
    #[test_case(12, 8 => 8 ; "the_next_step")]
    fn images_to_evict(total: usize, fitting: usize) -> usize {
        evicted(total, fitting)
    }

    /// Image sizes from a small screenshot to one at the limit of an image.
    #[test_case(|_| 100 ; "equal")]
    #[test_case(|n| 40 + n * 37 % 140 ; "mixed")]
    #[test_case(|n| if n % 5 == 0 { 300 } else { 20 } ; "a_large_one_now_and_then")]
    fn an_eviction_holds_for_several_images(size: fn(usize) -> usize) {
        const ROOM: usize = 1000;
        const IMAGES: usize = 400;
        let mut steps = 0;
        let mut last = 0;
        for total in 1..=IMAGES {
            let mut bytes = 0;
            let fitting = (0..total)
                .rev()
                .take_while(|&n| {
                    bytes += size(n);
                    bytes <= ROOM
                })
                .count();
            let gone = evicted(total, fitting);
            assert!(gone >= last, "an evicted image must not come back");
            assert!(gone >= total - fitting, "the rest must fit");
            assert!(total - gone >= fitting.div_ceil(2), "half must stay");
            steps += usize::from(gone != last);
            last = gone;
        }
        assert!(
            steps * 3 <= IMAGES,
            "{steps} steps break the cache too often"
        );
    }

    #[test]
    fn verdicts_are_bounded() {
        let source = png(HIGH_EDGE, 4);
        for side in (LOW_EDGE..).take(MAX_VERDICTS + 2) {
            rewrite_for(&source, &edge(side));
        }
        assert_eq!(
            source.findings.verdicts.lock_unpoisoned().len(),
            MAX_VERDICTS
        );
    }

    fn gradient(width: u32, height: u32) -> DynamicImage {
        DynamicImage::ImageRgb8(RgbImage::from_fn(width, height, |x, y| {
            Rgb([x as u8, y as u8, (x ^ y) as u8])
        }))
    }

    fn file(img: &DynamicImage, format: ImageFormat) -> Vec<u8> {
        let mut out = Cursor::new(Vec::new());
        img.write_to(&mut out, format).unwrap();
        out.into_inner()
    }

    fn decoded(payload: &str) -> DynamicImage {
        image::load_from_memory(&STANDARD.decode(payload).unwrap()).unwrap()
    }

    /// Noise with every channel near black or white, which not even a JPEG of
    /// the same size brings under the default limits.
    /// The camera was held upright, and the pixels lie on their side.
    #[test]
    fn a_rewritten_photo_stands_as_it_was_taken() {
        /// "Turn it by 90 degrees", in the one entry of a TIFF directory.
        const TURNED: &[u8] = b"\xff\xe1\x00\x22Exif\0\0II*\0\x08\0\0\0\
            \x01\0\x12\x01\x03\0\x01\0\0\0\x06\0\0\0\0\0\0\0";
        const START: usize = 2;
        let mut photo = file(&gradient(HIGH_EDGE, LOW_EDGE), ImageFormat::Jpeg);
        photo.splice(START..START, TURNED.iter().copied());
        let source = ImageSource::new(ImageMediaType::Jpeg, STANDARD.encode(&photo).into());

        assert!(matches!(fix(&source, &edge(HIGH_EDGE)), Fix::Keep));
        let rewritten = decoded(&rewrite_for(&source, &edge(LOW_EDGE)).data);

        assert_eq!(rewritten.height(), LOW_EDGE);
        assert!(rewritten.width() < LOW_EDGE);
    }

    fn harsh_noise(side: u32) -> DynamicImage {
        let mut pixels = decoded(&noise_image(side, side).data).into_rgb8();
        for channel in pixels.iter_mut() {
            let shade = *channel / 8;
            *channel = if *channel % 2 == 0 { shade } else { !shade };
        }
        let img = DynamicImage::ImageRgb8(pixels);
        assert!(
            file(&img, ImageFormat::Jpeg).len() > FORMER_BYTES,
            "the fixture must not fit"
        );
        img
    }

    /// The payload makima sent before a model could declare its limits, made
    /// without the code under test.
    fn formerly_sent(payload: &str) -> String {
        let bytes = STANDARD.decode(payload).unwrap();
        let mut img = decoded(payload);
        if img.width().max(img.height()) <= FORMER_EDGE && bytes.len() <= FORMER_BYTES {
            return payload.to_owned();
        }
        let photo = image::guess_format(&bytes).unwrap() == ImageFormat::Jpeg;
        let lossless = (!photo).then_some((ImageFormat::Png, FORMER_EDGE));
        let lossy = FORMER_LOSSY_EDGES.map(|edge| (ImageFormat::Jpeg, edge));
        for (format, edge) in lossless.into_iter().chain(lossy) {
            if img.width().max(img.height()) > edge {
                img = img.resize(edge, edge, FilterType::Triangle);
            }
            let sent = file(&img, format);
            if sent.len() <= FORMER_BYTES {
                return STANDARD.encode(sent);
            }
        }
        panic!("the image was never sent");
    }

    #[test_case(gradient(64, 48), ImageFormat::Png ; "small_png")]
    #[test_case(gradient(FORMER_EDGE, 40), ImageFormat::Png ; "png_at_the_edge")]
    #[test_case(gradient(FORMER_EDGE + 1, 40), ImageFormat::Png ; "png_past_the_edge")]
    #[test_case(gradient(300, 3000), ImageFormat::Png ; "tall_png")]
    #[test_case(gradient(640, 480), ImageFormat::Jpeg ; "small_jpeg")]
    #[test_case(gradient(3000, 300), ImageFormat::Jpeg ; "wide_jpeg")]
    #[test_case(gradient(64, 48), ImageFormat::Gif ; "small_gif")]
    #[test_case(gradient(3000, 30), ImageFormat::Gif ; "wide_gif")]
    #[test_case(gradient(3000, 30), ImageFormat::WebP ; "wide_webp")]
    #[test_case(decoded(&noise_png().data), ImageFormat::Png ; "heavy_png")]
    #[test_case(harsh_noise(1500), ImageFormat::Jpeg ; "jpeg_heavy_at_its_own_size")]
    fn a_model_that_declares_nothing_is_sent_the_bytes_it_always_was(
        img: DynamicImage,
        format: ImageFormat,
    ) {
        let info = ModelInfo {
            supports_vision: Some(true),
            ..ModelInfo::id_only("plain".into())
        };
        let model = Model::from_info("test", &info, &ModelTiers::default());
        let payload = STANDARD.encode(file(&img, format));
        let source = ImageSource::new(media_type(format).unwrap(), Arc::from(payload.as_str()));
        let messages = [Message {
            content: vec![ContentBlock::Image { source }],
            ..Default::default()
        }];
        let sent = smol::block_on(adapt_images_for_model(&model, &messages));
        let ContentBlock::Image { source } = &sent[0].content[0] else {
            panic!("the image must be sent as an image");
        };
        assert!(
            *source.data == formerly_sent(&payload),
            "the payload must not change"
        );
    }

    #[test]
    fn compressing_keeps_what_fits_and_shrinks_what_does_not() {
        let source = noise_png();
        let kept = compress_image(&source, source.data.len()).unwrap();
        assert!(Arc::ptr_eq(&kept.data, &source.data));
        assert!(compress_image(&source, LIGHT).unwrap().data.len() <= LIGHT);
        let unreadable = ImageSource::new(ImageMediaType::Png, Arc::from(NOT_AN_IMAGE));
        assert!(compress_image(&unreadable, LIGHT).is_none());
    }

    /// Truncating the payload to a header proves the megabytes behind it are
    /// never decoded to answer the question every turn asks: does this fit.
    #[test_case(noise_png(), PNG_HEADER_CHARS, ImageFormat::Png ; "png_signature_and_ihdr")]
    #[test_case(rewrite(&noise_png()), JPEG_HEADER_CHARS, ImageFormat::Jpeg ; "jpeg_up_to_its_frame_header")]
    fn dimensions_are_read_from_a_prefix_of_the_payload(
        source: ImageSource,
        chars: usize,
        format: ImageFormat,
    ) {
        assert!(
            source.data.len() > chars,
            "the prefix must be a fraction of the payload"
        );
        assert_eq!(
            probe_prefix(&source.data[..chars]),
            Some((format, DEFAULT_MAX_EDGE, NOISE_HEIGHT))
        );
    }

    /// A prefix a reader cannot make sense of is not a verdict, so probing
    /// gives up and leaves the caller to decode the whole payload. Slicing a
    /// payload that is not base64, or shorter than one group, must not panic.
    #[test_case(NOT_AN_IMAGE ; "not_an_image")]
    #[test_case(NOT_TEXT ; "not_even_text")]
    #[test_case(SHORTER_THAN_A_GROUP ; "shorter_than_one_base64_group")]
    fn an_unreadable_prefix_gives_up_rather_than_panicking(data: &str) {
        assert!(probe_prefix(data).is_none());
    }
}
