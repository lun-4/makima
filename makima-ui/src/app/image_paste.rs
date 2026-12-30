use std::path::PathBuf;
use std::thread;

use crate::image::{self, ATTACHED_LIMIT_ERROR};
use flume::TryRecvError;
use makima_agent::{ImageMediaType, ImageSource};

use crate::repaint::Dirty;

use super::{App, Notice};

const IMAGE_NOT_SUPPORTED_MSG: &str = "Model does not support image input";

impl App {
    pub(super) fn start_file_image_paste(&mut self, path: PathBuf, media_type: ImageMediaType) {
        let msg = format!("Reading {}...", path.display());
        self.spawn_image_load(msg, move || image::load_file_image(&path, media_type));
    }

    pub(super) fn start_image_paste(&mut self) {
        self.spawn_image_load("Reading clipboard...".into(), image::load_clipboard_image);
    }

    fn spawn_image_load(
        &mut self,
        flash: String,
        f: impl FnOnce() -> Result<ImageSource, String> + Send + 'static,
    ) {
        if !self.focused_supports_vision() {
            self.notify(Notice::warn(IMAGE_NOT_SUPPORTED_MSG));
            return;
        }
        let (tx, rx) = flume::bounded(1);
        thread::spawn(move || {
            let _ = tx.send(f());
        });
        self.image_paste_rx.push(rx);
        self.notify(Notice::info(flash));
    }

    /// For when the tab goes. Until then an image waits for the chat it was
    /// pasted in to come to the front.
    pub(super) fn attach_parked_images(&mut self) {
        let mut read = Vec::new();
        for (chat, parked) in &mut self.parked_inputs {
            parked.image_pastes.retain(|paste| {
                let result = paste.try_recv();
                read.extend(result.iter().flatten().map(|image| (*chat, image.clone())));
                result.is_err_and(|error| error == TryRecvError::Empty)
            });
        }
        for (chat, source) in read {
            let is_attached = self.change_parked(chat, |input| {
                let has_room = image::has_room_for(input.pending_images(), &source);
                if has_room {
                    input.attach_image(source);
                }
                has_room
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
            let Ok(result) = self.image_paste_rx[i].try_recv() else {
                i += 1;
                continue;
            };
            self.image_paste_rx.swap_remove(i);
            dirty = Dirty::YES;
            match result {
                Ok(source) => {
                    if !self.focused_supports_vision() {
                        self.notify(Notice::warn(IMAGE_NOT_SUPPORTED_MSG));
                    } else if !image::has_room_for(self.input_box.pending_images(), &source) {
                        self.paste_failed(ATTACHED_LIMIT_ERROR);
                    } else {
                        self.input_box.attach_image(source);
                        self.notify(Notice::info("Image attached"));
                    }
                }
                Err(error) => self.paste_failed(&error),
            }
        }
        dirty
    }

    fn paste_failed(&mut self, error: &str) {
        self.notify(Notice::error(format!("Image paste failed: {error}")));
    }
}
