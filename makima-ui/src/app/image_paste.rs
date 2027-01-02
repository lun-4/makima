use std::path::PathBuf;
use std::thread;

use crate::components::input::{ImagePaste, Pasted};
use crate::image::{self, ATTACHED_LIMIT_ERROR, ImageLink};
use flume::TryRecvError;
use makima_agent::ImageMediaType;

use crate::repaint::Dirty;

use super::{App, Notice};

pub(super) const IMAGE_NOT_SUPPORTED_MSG: &str = "Model does not support image input";
const LINK_GONE: &str = "its link is not in the prompt any more";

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
    /// one that was read already is attached again as it was.
    pub(super) fn fetch_image_links(&mut self, links: Vec<ImageLink>) {
        for link in links {
            match self.fetched_images.get(&link.url) {
                Some(Some(fetched)) => {
                    let pasted = Pasted {
                        replaces: Some(link.markdown),
                        ..fetched.clone()
                    };
                    self.attach(pasted);
                }
                Some(None) => {}
                None => {
                    self.fetched_images.insert(link.url.clone(), None);
                    let msg = format!("Reading {}...", link.url);
                    let url = Some(link.url.clone());
                    self.spawn_image_load(msg, url, move || image::load_url(link));
                }
            }
        }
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
            parked.image_pastes.retain(|paste| {
                let result = paste.reading.try_recv();
                read.extend(result.iter().flatten().map(|image| (*chat, image.clone())));
                result.is_err_and(|error| error == TryRecvError::Empty)
            });
        }
        for (chat, pasted) in read {
            let is_attached = self.change_parked(chat, |input| {
                let has_room = image::has_room_for(input.pending_images(), &pasted.source);
                has_room && input.attach_pasted(pasted)
            });
            if !is_attached {
                self.paste_failed(ATTACHED_LIMIT_ERROR);
            }
        }
    }

    pub fn poll_image_paste(&mut self) -> Dirty {
        let mut dirty = Dirty::NO;
        let mut i = 0;
        while i < self.image_paste_rx.len() {
            let Ok(result) = self.image_paste_rx[i].reading.try_recv() else {
                i += 1;
                continue;
            };
            let url = self.image_paste_rx.swap_remove(i).url;
            dirty = Dirty::YES;
            match (result, url) {
                (Ok(pasted), url) => {
                    if let Some(url) = url {
                        self.fetched_images.insert(url, Some(pasted.clone()));
                    }
                    self.attach(pasted);
                }
                (Err(error), url) => {
                    if let Some(url) = url {
                        self.fetched_images.remove(&url);
                    }
                    self.paste_failed(&error);
                }
            }
        }
        dirty
    }

    fn attach(&mut self, pasted: Pasted) {
        if !self.focused_supports_vision() {
            self.notify(Notice::warn(IMAGE_NOT_SUPPORTED_MSG));
        } else if !image::has_room_for(self.input_box.pending_images(), &pasted.source) {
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
