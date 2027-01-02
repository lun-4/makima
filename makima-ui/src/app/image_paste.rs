use std::path::PathBuf;
use std::thread;

use crate::components::input::{ImagePaste, Pasted};
use crate::image::{self, ATTACHED_LIMIT_ERROR, ImageLink};
use flume::TryRecvError;
use makima_agent::{ImageMediaType, ImageSource};

use crate::repaint::Dirty;

use super::{App, Notice};

pub(super) const IMAGE_NOT_SUPPORTED_MSG: &str = "Model does not support image input";
const LINK_GONE: &str = "its link is not in the prompt any more";
const READING_STOPPED: &str = "the reading stopped before it was done";
/// Links of images read at once.
const MOST_LINKS: usize = 8;
const TOO_MANY_LINKS: &str = "Links of images read at once, at most:";
/// Images read from the web that are kept, so their addresses are not read
/// again.
const MOST_FETCHED: usize = 16;

/// What became of an address of `![alt](url)`.
pub(crate) enum Fetched {
    /// With the links that wait for it.
    Reading(Vec<String>),
    Read(Pasted),
}

impl App {
    pub(super) fn start_file_image_paste(&mut self, path: PathBuf, media_type: ImageMediaType) {
        let msg = format!("Reading {}...", path.display());
        self.spawn_image_load(msg, None, move || image::load_file(&path, media_type));
    }

    /// The image on the clipboard, or the one whose path it holds.
    pub(super) fn start_image_paste(&mut self) {
        let cwd = self.focused_cwd();
        let load = move || image::load_clipboard(&cwd);
        self.spawn_image_load("Reading clipboard...".into(), None, load);
    }

    /// Reads the images of the `![alt](url)` in {links}, each address once:
    /// one that was read already is attached again as it was, and a link to
    /// one that is read waits for it.
    pub(super) fn fetch_image_links(&mut self, links: Vec<ImageLink>) {
        if links.is_empty() {
            return;
        }
        if !self.focused_supports_vision() {
            return self.notify(Notice::warn(IMAGE_NOT_SUPPORTED_MSG));
        }
        if links.len() > MOST_LINKS {
            self.notify(Notice::warn(format!("{TOO_MANY_LINKS} {MOST_LINKS}")));
        }
        for link in links.into_iter().take(MOST_LINKS) {
            match self.fetched_images.get_mut(&link.url) {
                Some(Fetched::Read(read)) => {
                    let pasted = Pasted {
                        replaces: Some(link.markdown),
                        ..read.clone()
                    };
                    self.attach(pasted);
                }
                Some(Fetched::Reading(waiting)) => waiting.push(link.markdown),
                None => {
                    let reading = Fetched::Reading(vec![link.markdown]);
                    self.fetched_images.insert(link.url.clone(), reading);
                    let msg = format!("Reading {}...", link.url);
                    let url = link.url.clone();
                    self.spawn_image_load(msg, Some(link.url), move || image::load_url(&url));
                }
            }
        }
    }

    /// What was read for an address: the image for each link that waited for
    /// it. It is kept, so the address is not read again.
    fn settle(
        &mut self,
        url: Option<String>,
        result: Result<Pasted, String>,
    ) -> Result<Vec<Pasted>, String> {
        let Some(url) = url else {
            return result.map(|pasted| vec![pasted]);
        };
        let waiting = match self.fetched_images.remove(&url) {
            Some(Fetched::Reading(waiting)) => waiting,
            _ => Vec::new(),
        };
        let read = result?;
        if self.fetched_images.len() >= MOST_FETCHED {
            let is_read = |(url, fetched): (&String, &Fetched)| {
                matches!(fetched, Fetched::Read(_)).then(|| url.clone())
            };
            if let Some(old) = self.fetched_images.iter().find_map(is_read) {
                self.fetched_images.remove(&old);
            }
        }
        self.fetched_images.insert(url, Fetched::Read(read.clone()));
        let each = waiting.into_iter().map(|markdown| Pasted {
            replaces: Some(markdown),
            ..read.clone()
        });
        Ok(each.collect())
    }

    fn spawn_image_load(
        &mut self,
        flash: String,
        url: Option<String>,
        f: impl FnOnce() -> Result<Pasted, String> + Send + 'static,
    ) {
        if !self.focused_supports_vision() {
            self.notify(Notice::warn(IMAGE_NOT_SUPPORTED_MSG));
            if let Some(url) = url {
                self.fetched_images.remove(&url);
            }
            return;
        }
        let (tx, reading) = flume::bounded(1);
        thread::spawn(move || {
            let _ = tx.send(f());
        });
        self.image_paste_rx.push(ImagePaste { reading, url });
        self.notify(Notice::info(flash));
    }

    /// For when the tab goes. Until then an image waits for the chat it was
    /// pasted in to come to the front.
    pub(super) fn attach_parked_images(&mut self) {
        let mut read = Vec::new();
        for (chat, parked) in &mut self.parked_inputs {
            parked
                .image_pastes
                .retain(|paste| match paste.reading.try_recv() {
                    Err(TryRecvError::Empty) => true,
                    result => {
                        let result = result.unwrap_or_else(|_| Err(READING_STOPPED.into()));
                        read.push((*chat, paste.url.clone(), result));
                        false
                    }
                });
        }
        for (chat, url, result) in read {
            let pasted = match self.settle(url, result) {
                Ok(pasted) => pasted,
                Err(error) => {
                    self.paste_failed(&error);
                    continue;
                }
            };
            for pasted in pasted {
                let refusal = self.change_parked(chat, |input| {
                    if !is_reused(&pasted, input.pending_images())
                        && !image::has_room_for(input.pending_images(), &pasted.source)
                    {
                        Some(ATTACHED_LIMIT_ERROR)
                    } else {
                        (!input.attach_pasted(pasted)).then_some(LINK_GONE)
                    }
                });
                if let Some(refusal) = refusal {
                    self.paste_failed(refusal);
                }
            }
        }
    }

    pub fn poll_image_paste(&mut self) -> Dirty {
        let mut dirty = Dirty::NO;
        let mut i = 0;
        while i < self.image_paste_rx.len() {
            let result = match self.image_paste_rx[i].reading.try_recv() {
                Ok(result) => result,
                Err(TryRecvError::Empty) => {
                    i += 1;
                    continue;
                }
                Err(TryRecvError::Disconnected) => Err(READING_STOPPED.into()),
            };
            let url = self.image_paste_rx.swap_remove(i).url;
            dirty = Dirty::YES;
            match self.settle(url, result) {
                Ok(pasted) => pasted.into_iter().for_each(|pasted| self.attach(pasted)),
                Err(error) => self.paste_failed(&error),
            }
        }
        dirty
    }

    fn attach(&mut self, pasted: Pasted) {
        let images = self.input_box.pending_images();
        let is_reused = is_reused(&pasted, images);
        if !self.focused_supports_vision() {
            self.notify(Notice::warn(IMAGE_NOT_SUPPORTED_MSG));
        } else if !is_reused && !image::has_room_for(images, &pasted.source) {
            self.paste_failed(ATTACHED_LIMIT_ERROR);
        } else if self.input_box.attach_pasted(pasted) {
            self.notify(Notice::info("Image attached"));
        } else {
            self.paste_failed(LINK_GONE);
        }
    }

    fn paste_failed(&mut self, error: &str) {
        self.notify(Notice::error(format!("Image paste failed: {error}")));
    }
}

/// Whether {pasted} takes the place of a link with an image that is attached
/// already, and so takes no more room.
fn is_reused(pasted: &Pasted, images: &[ImageSource]) -> bool {
    pasted.replaces.is_some() && images.contains(&pasted.source)
}
