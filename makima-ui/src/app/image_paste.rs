use std::mem;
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

impl App {
    pub(super) fn start_file_image_paste(&mut self, path: PathBuf, media_type: ImageMediaType) {
        let msg = format!("Reading {}...", path.display());
        self.spawn_image_load(msg, None, Vec::new(), move || {
            image::load_file(&path, media_type)
        });
    }

    /// The image on the clipboard, or the one whose path it holds.
    pub(super) fn start_image_paste(&mut self) {
        let cwd = self.focused_cwd();
        let load = move || image::load_clipboard(&cwd);
        self.spawn_image_load("Reading clipboard...".into(), None, Vec::new(), load);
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
        let mut is_told = false;
        for link in links {
            let reading = self.image_paste_rx.iter_mut();
            let mut reading = reading.filter(|paste| paste.url.is_some());
            if let Some(paste) = reading.find(|paste| paste.url.as_ref() == Some(&link.url)) {
                paste.links.push(link.markdown);
            } else if let Some(read) = self.fetched_images.get(&link.url) {
                let pasted = Pasted {
                    replaces: Some(link.markdown),
                    ..read.clone()
                };
                self.attach(pasted);
            } else if self
                .image_paste_rx
                .iter()
                .filter(|paste| paste.url.is_some())
                .count()
                >= MOST_LINKS
            {
                if !mem::replace(&mut is_told, true) {
                    self.notify(Notice::warn(format!("{TOO_MANY_LINKS} {MOST_LINKS}")));
                }
            } else {
                let msg = format!("Reading {}...", link.url);
                let url = link.url.clone();
                let links = vec![link.markdown];
                self.spawn_image_load(msg, Some(link.url), links, move || image::load_url(&url));
            }
        }
    }

    /// What was read for {paste}: the image for each link that waited for it.
    /// It is kept, so the address is not read again.
    fn settle(
        &mut self,
        paste: ImagePaste,
        result: Result<Pasted, String>,
    ) -> Result<Vec<Pasted>, String> {
        let Some(url) = paste.url else {
            return result.map(|pasted| vec![pasted]);
        };
        let read = result?;
        if self.fetched_images.len() >= MOST_FETCHED
            && let Some(old) = self.fetched_images.keys().next().cloned()
        {
            self.fetched_images.remove(&old);
        }
        self.fetched_images.insert(url, read.clone());
        let each = paste.links.into_iter().map(|markdown| Pasted {
            replaces: Some(markdown),
            ..read.clone()
        });
        Ok(each.collect())
    }

    /// Whether Ctrl+V or an empty paste would read the clipboard twice.
    pub(super) fn reads_pasted(&self) -> bool {
        self.image_paste_rx.iter().any(|paste| paste.url.is_none())
    }

    /// Lets go of what is read for links that are not in the prompt any more,
    /// so a message does not wait for them.
    pub(super) fn forget_gone_links(&mut self) {
        let text = self.input_box.buffer.value();
        self.image_paste_rx.retain(|paste| {
            paste.url.is_none() || paste.links.iter().any(|link| text.contains(link.as_str()))
        });
    }

    fn spawn_image_load(
        &mut self,
        flash: String,
        url: Option<String>,
        links: Vec<String>,
        f: impl FnOnce() -> Result<Pasted, String> + Send + 'static,
    ) {
        if !self.focused_supports_vision() {
            return self.notify(Notice::warn(IMAGE_NOT_SUPPORTED_MSG));
        }
        let (tx, reading) = flume::bounded(1);
        thread::spawn(move || {
            let _ = tx.send(f());
        });
        self.image_paste_rx.push(ImagePaste {
            reading,
            url,
            links,
        });
        self.notify(Notice::info(flash));
    }

    /// For when the tab goes. Until then an image waits for the chat it was
    /// pasted in to come to the front.
    pub(super) fn attach_parked_images(&mut self) {
        let mut read = Vec::new();
        for (chat, parked) in &mut self.parked_inputs {
            for paste in mem::take(&mut parked.image_pastes) {
                match paste.reading.try_recv() {
                    Err(TryRecvError::Empty) => parked.image_pastes.push(paste),
                    result => {
                        let result = result.unwrap_or_else(|_| Err(READING_STOPPED.into()));
                        read.push((*chat, paste, result));
                    }
                }
            }
        }
        for (chat, paste, result) in read {
            let pasted = match self.settle(paste, result) {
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
                        let is_there = input.pending_images().contains(&pasted.source);
                        (!input.attach_pasted(pasted) && !is_there).then_some(LINK_GONE)
                    }
                });
                if let Some(refusal) = refusal {
                    self.paste_failed(refusal);
                }
            }
        }
    }

    /// In the order they were pasted, of those that are read.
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
            let paste = self.image_paste_rx.remove(i);
            dirty = Dirty::YES;
            match self.settle(paste, result) {
                Ok(pasted) => pasted.into_iter().for_each(|pasted| self.attach(pasted)),
                Err(error) => self.paste_failed(&error),
            }
        }
        dirty
    }

    fn attach(&mut self, pasted: Pasted) {
        let images = self.input_box.pending_images();
        let is_reused = is_reused(&pasted, images);
        let is_there = images.contains(&pasted.source);
        if !self.focused_supports_vision() {
            self.notify(Notice::warn(IMAGE_NOT_SUPPORTED_MSG));
        } else if !is_reused && !image::has_room_for(images, &pasted.source) {
            self.paste_failed(ATTACHED_LIMIT_ERROR);
        } else if self.input_box.attach_pasted(pasted) {
            self.notify(Notice::info("Image attached"));
        } else if !is_there {
            // A link typed twice waits twice for the one that took its place.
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
