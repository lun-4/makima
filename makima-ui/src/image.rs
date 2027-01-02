use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use image::{ImageBuffer, ImageFormat, ImageReader, RgbaImage};
use makima_agent::{ImageMediaType, ImageSource};
use url::Url;

use crate::components::input::Pasted;
pub(crate) use makima_providers::image_file::{
    ATTACHED_LIMIT_ERROR, MAX_IMAGE_BYTES, has_room_for, load_file_image, media_type_for,
    size_limit_error,
};

const MAX_CLIPBOARD_PIXELS: usize = 8_000_000;
/// Stands in for `#`, which `shell_words` reads as the start of a comment. No
/// path contains it.
const HASH_PLACEHOLDER: &str = "\0";
const CLIPBOARD_NAME: &str = "clipboard.png";
const LINK_HEAD: &str = "![";
const LINK_MIDDLE: &str = "](";
const LINK_TAIL: char = ')';
const LINK_OPEN: char = '(';
const WEB_SCHEMES: [&str; 2] = ["http", "https"];
pub(crate) const NOT_AN_IMAGE: &str = "the address gives no PNG, JPEG, GIF or WebP image";
/// How long reading the address of an image may take in all, redirects and
/// retries included. After that its text stays as it is.
const LINK_DEADLINE: Duration = Duration::from_secs(15);
const LINK_TIMED_OUT: &str = "the address timed out after";
pub(crate) const NO_CLIPBOARD_IMAGE: &str = "the clipboard holds no image, and no path of one";

/// `![alt](url)` in a prompt, with a web address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ImageLink {
    pub(crate) markdown: String,
    pub(crate) url: String,
}

#[cfg(test)]
fn try_parse_image_path(text: &str) -> Option<(PathBuf, ImageMediaType)> {
    try_parse_image_path_in(text, None)
}

/// Reads `text` as one shell word, since terminals quote a dropped path in
/// different ways. Unless that names a file, `text` is taken as a raw path.
/// With {cwd}, a relative path of a file in {cwd} is taken too.
fn try_parse_image_path_in(text: &str, cwd: Option<&Path>) -> Option<(PathBuf, ImageMediaType)> {
    let text = text.trim();
    let raw = text.trim_matches('\'').replace("\\ ", " ");
    let word = shell_word(text);
    word.as_deref()
        .and_then(image_path)
        .filter(|(path, _)| path.is_file())
        .or_else(|| image_path(&raw))
        .or_else(|| {
            let cwd = cwd?;
            let words = word.into_iter().chain([raw]);
            words.filter_map(|word| file_in(cwd, &word)).next()
        })
}

/// {relative} as a file of an image in {cwd}, or below it.
fn file_in(cwd: &Path, relative: &str) -> Option<(PathBuf, ImageMediaType)> {
    let path = Path::new(relative);
    if relative.is_empty() || path.is_absolute() || relative.contains("://") {
        return None;
    }
    let media_type = media_type_for(path)?;
    let file = cwd.join(path).canonicalize().ok()?;
    let inside = cwd.canonicalize().is_ok_and(|cwd| file.starts_with(cwd));
    (inside && file.is_file()).then_some((file, media_type))
}

/// The images whose paths `text` lists. `None` if it says anything else.
pub fn listed_images(text: &str) -> Option<Vec<(PathBuf, ImageMediaType)>> {
    listed_images_in(text, None)
}

/// Like [`listed_images`], and with {cwd} also relative paths of files that
/// are in it.
pub fn listed_images_in(text: &str, cwd: Option<&Path>) -> Option<Vec<(PathBuf, ImageMediaType)>> {
    let lines = text.lines().filter(|line| !line.trim().is_empty());
    let images: Vec<_> = lines
        .map(|line| try_parse_image_path_in(line, cwd))
        .collect::<Option<_>>()?;
    (!images.is_empty()).then_some(images)
}

/// The name a chip gives the file at {path}.
pub(crate) fn file_name(path: &Path) -> String {
    let name = path.file_name().map(|name| name.to_string_lossy());
    name.map_or_else(|| path.display().to_string(), |name| name.into_owned())
}

pub(crate) fn load_file(path: &Path, media_type: ImageMediaType) -> Result<Pasted, String> {
    let source = load_file_image(path, media_type)?;
    Ok(Pasted {
        source,
        name: file_name(path),
        replaces: None,
    })
}

/// The image on the clipboard, or else the image whose path the clipboard
/// holds as text.
pub(crate) fn load_clipboard(cwd: &Path) -> Result<Pasted, String> {
    match load_clipboard_image() {
        Ok(source) => Ok(Pasted {
            source,
            name: CLIPBOARD_NAME.to_owned(),
            replaces: None,
        }),
        Err(error) => {
            let text = arboard::Clipboard::new().and_then(|mut it| it.get_text());
            let text = text.map_err(|_| format!("{NO_CLIPBOARD_IMAGE} ({error})"))?;
            let (path, media_type) = try_parse_image_path_in(&text, Some(cwd))
                .ok_or_else(|| format!("{NO_CLIPBOARD_IMAGE} ({error})"))?;
            load_file(&path, media_type)
        }
    }
}

/// Every `![alt](url)` of {text} whose address is on the web.
pub(crate) fn image_links(text: &str) -> Vec<ImageLink> {
    text.match_indices(LINK_HEAD)
        .filter_map(|(start, _)| link_at(&text[start..]))
        .collect()
}

/// The `![alt](url)` that {text} ends with, if its address is on the web.
pub(crate) fn link_at_end(text: &str) -> Option<ImageLink> {
    let start = text.rfind(LINK_HEAD)?;
    link_at(&text[start..]).filter(|link| link.markdown.len() == text.len() - start)
}

pub(crate) fn starts_with_link(text: &str) -> bool {
    link_at(text).is_some()
}

/// The `![alt](url)` that {text} starts with.
fn link_at(text: &str) -> Option<ImageLink> {
    let rest = text.strip_prefix(LINK_HEAD)?;
    let alt = &rest[..rest.find(['[', ']', '\n'])?];
    let rest = rest[alt.len()..].strip_prefix(LINK_MIDDLE)?;
    let end = link_end(rest)?;
    let url = &rest[..end];
    let parsed = Url::parse(url).ok()?;
    if !WEB_SCHEMES.contains(&parsed.scheme()) {
        return None;
    }
    let length = LINK_HEAD.len() + alt.len() + LINK_MIDDLE.len() + end + LINK_TAIL.len_utf8();
    Some(ImageLink {
        markdown: text[..length].to_owned(),
        url: url.to_owned(),
    })
}

/// Where the address that {rest} starts with ends, at the `)` that closes the
/// link. Parentheses inside it come in pairs, as in `Foo_(bar).png`.
fn link_end(rest: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (at, c) in rest.char_indices() {
        match c {
            LINK_OPEN => depth += 1,
            LINK_TAIL if depth == 0 => return Some(at),
            LINK_TAIL => depth -= 1,
            c if c.is_whitespace() => return None,
            _ => {}
        }
    }
    None
}

/// The last part of the path of {url}, or its host.
pub(crate) fn url_name(url: &str) -> String {
    let parsed = Url::parse(url).ok();
    let segment = parsed.as_ref().and_then(|url| {
        let last = url.path_segments()?.rev().find(|part| !part.is_empty())?;
        Some(last.to_owned())
    });
    let host = parsed.as_ref().and_then(Url::host_str).map(str::to_owned);
    segment.or(host).unwrap_or_else(|| url.to_owned())
}

/// Reads {url} through the guard against private addresses of
/// `makima.net.request`, and takes only what is an image.
pub(crate) fn load_url(url: &str) -> Result<Pasted, String> {
    load_url_within(url, LINK_DEADLINE)
}

fn load_url_within(url: &str, deadline: Duration) -> Result<Pasted, String> {
    let timed_out = async {
        smol::Timer::after(deadline).await;
        Err(format!(
            "{LINK_TIMED_OUT} {} s: {url}",
            deadline.as_secs_f32()
        ))
    };
    let fetched = makima_lua::fetch_guarded(url, MAX_IMAGE_BYTES);
    let bytes = smol::block_on(smol::future::or(fetched, timed_out))?;
    let source = image_of(&bytes)?;
    Ok(Pasted {
        source,
        name: url_name(url),
        replaces: None,
    })
}

/// {bytes} as an image of a format that is taken, if they are one.
pub(crate) fn image_of(bytes: &[u8]) -> Result<ImageSource, String> {
    let media_type = match image::guess_format(bytes).map_err(|_| NOT_AN_IMAGE)? {
        ImageFormat::Png => ImageMediaType::Png,
        ImageFormat::Jpeg => ImageMediaType::Jpeg,
        ImageFormat::Gif => ImageMediaType::Gif,
        ImageFormat::WebP => ImageMediaType::Webp,
        _ => return Err(NOT_AN_IMAGE.to_owned()),
    };
    let reader = ImageReader::new(io::Cursor::new(bytes)).with_guessed_format();
    reader
        .map_err(|_| NOT_AN_IMAGE)?
        .into_dimensions()
        .map_err(|_| NOT_AN_IMAGE)?;
    let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
    Ok(ImageSource::new(media_type, Arc::from(encoded)))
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

pub fn load_clipboard_image() -> Result<ImageSource, String> {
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
    use std::net::TcpListener;
    use std::slice;

    use super::*;
    use tempfile::tempdir;
    use test_case::test_case;

    /// A server that takes the connection and never answers.
    #[test]
    fn an_address_that_never_answers_times_out() {
        const SHORT_DEADLINE: Duration = Duration::from_millis(200);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let authority = listener.local_addr().unwrap().to_string();
        makima_lua::set_allowed_private_hosts(slice::from_ref(&authority));
        let url = format!("http://{authority}/shot.png");
        let error = load_url_within(&url, SHORT_DEADLINE).err().unwrap();
        assert!(error.starts_with(LINK_TIMED_OUT), "{error}");
    }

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

    #[test_case("shot.png", true ; "in_the_folder")]
    #[test_case("sub/deep.png", true ; "below_it")]
    #[test_case("'sub/deep.png'", true ; "quoted")]
    #[test_case("../outside.png", false ; "above_it")]
    #[test_case("missing.png", false ; "missing")]
    #[test_case("notes.txt", false ; "no_image")]
    fn a_relative_path_is_taken_inside_the_working_folder(pasted: &str, taken: bool) {
        let root = tempdir().unwrap();
        let cwd = root.path().join("work");
        fs::create_dir_all(cwd.join("sub")).unwrap();
        for file in [
            "work/shot.png",
            "work/sub/deep.png",
            "outside.png",
            "work/notes.txt",
        ] {
            fs::write(root.path().join(file), b"").unwrap();
        }
        let found = listed_images_in(pasted, Some(&cwd));
        assert_eq!(found.is_some(), taken, "{found:?}");
        assert!(listed_images(pasted).is_none(), "not without a folder");
    }

    #[test_case("see ![](https://a.b/c.png)", Some("https://a.b/c.png") ; "plain")]
    #[test_case("![a shot](http://a.b/c?d=1)", Some("http://a.b/c?d=1") ; "with_alt_and_query")]
    #[test_case("![](file:///etc/passwd)", None ; "a_file")]
    #[test_case("![](ftp://a.b/c.png)", None ; "not_the_web")]
    #[test_case("![](https://a.b/c d)", None ; "space_in_the_address")]
    #[test_case("![](https://a.b/c.png", None ; "not_closed")]
    #[test_case("[](https://a.b/c.png)", None ; "a_link_but_no_image")]
    #[test_case("![](https://a.b/Foo_(bar).png)", Some("https://a.b/Foo_(bar).png") ; "parentheses_in_pairs")]
    fn image_links_are_read_from_markdown(text: &str, url: Option<&str>) {
        let links = image_links(text);
        assert_eq!(links.first().map(|link| link.url.as_str()), url);
        assert_eq!(
            link_at_end(text).map(|link| link.url),
            url.map(str::to_owned)
        );
    }

    #[test]
    fn only_a_link_at_the_end_is_one_just_closed() {
        assert!(link_at_end("![](https://a.b/c.png) and more").is_none());
        let links = image_links("![](https://a.b/1.png) ![](https://a.b/2.png)");
        assert_eq!(links.len(), 2);
        assert_eq!(links[1].markdown, "![](https://a.b/2.png)");
    }

    #[test_case("https://a.b/shots/c.png", "c.png" ; "file")]
    #[test_case("https://a.b/shots/", "shots" ; "folder")]
    #[test_case("https://a.b", "a.b" ; "host")]
    fn a_link_is_named_by_its_path(url: &str, name: &str) {
        assert_eq!(url_name(url), name);
    }

    #[test]
    fn only_images_of_a_taken_format_are_taken() {
        let mut png = io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgba8(2, 2)
            .write_to(&mut png, ImageFormat::Png)
            .unwrap();
        let taken = image_of(png.get_ref()).unwrap();
        assert_eq!(taken.media_type, ImageMediaType::Png);
        assert_eq!(image_of(b"<html>no</html>"), Err(NOT_AN_IMAGE.to_owned()));
        let mut truncated = png.into_inner();
        truncated.truncate(12);
        assert_eq!(image_of(&truncated), Err(NOT_AN_IMAGE.to_owned()));
    }
}
