use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_lua::{
    CompleteParams, CompletionEvent, CompletionItem, CompletionUpdate, SessionClient,
};

use crate::theme::{ThemesProvider, apply_theme};

/// Finds the candidates for the arguments of a command.
pub(crate) trait Completer: Send + Sync {
    /// Each update replaces the one before, and the last one is finished.
    fn ask(&self, question: CompleteParams) -> flume::Receiver<CompletionUpdate>;

    fn poll(
        &self,
        updates: &flume::Receiver<CompletionUpdate>,
    ) -> Result<CompletionUpdate, flume::TryRecvError>;

    fn tell(&self, completion: u64, event: CompletionEvent);
}

impl Completer for SessionClient {
    fn ask(&self, question: CompleteParams) -> flume::Receiver<CompletionUpdate> {
        self.complete(question)
    }

    fn poll(
        &self,
        updates: &flume::Receiver<CompletionUpdate>,
    ) -> Result<CompletionUpdate, flume::TryRecvError> {
        self.poll_completion(updates)
    }

    fn tell(&self, completion: u64, event: CompletionEvent) {
        self.tell_completion(completion, event);
    }
}

/// Completes theme names, and previews the one that is highlighted.
pub(crate) struct ThemeCompletion {
    provider: Arc<dyn ThemesProvider>,
    previews: Mutex<Vec<ThemePreview>>,
}

struct ThemePreview {
    completion: u64,
    original: String,
    selected: String,
}

impl ThemeCompletion {
    pub(crate) fn new(provider: Arc<dyn ThemesProvider>) -> Self {
        Self {
            provider,
            previews: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn finish(&self, completion: u64, commit: bool) {
        let mut previews = self.previews.lock_unpoisoned();
        let Some(index) = previews
            .iter()
            .position(|preview| preview.completion == completion)
        else {
            return;
        };
        let was_owner = index + 1 == previews.len();
        let removed = previews.remove(index);
        let restored = if commit {
            removed.selected
        } else {
            removed.original
        };
        if let Some(next) = previews.get_mut(index) {
            next.original = restored.clone();
        }
        if was_owner {
            let theme = previews
                .last()
                .map_or(restored.as_str(), |preview| preview.selected.as_str());
            apply_theme(self.provider.as_ref(), theme);
        }
    }

    fn highlight(&self, completion: u64, theme: String) {
        let mut previews = self.previews.lock_unpoisoned();
        let index = previews
            .iter()
            .position(|preview| preview.completion == completion)
            .unwrap_or_else(|| {
                previews.push(ThemePreview {
                    completion,
                    original: self.provider.current_theme_name(),
                    selected: theme.clone(),
                });
                previews.len() - 1
            });
        if index + 1 == previews.len() {
            apply_theme(self.provider.as_ref(), &theme);
        }
        previews[index].selected = theme;
    }
}

impl Completer for ThemeCompletion {
    fn ask(&self, question: CompleteParams) -> flume::Receiver<CompletionUpdate> {
        let items = self
            .provider
            .names()
            .into_iter()
            .map(|name| CompletionItem {
                label: name.clone(),
                insertion: name,
                description: None,
                descend: false,
            })
            .collect();
        let (sender, updates) = flume::bounded(1);
        let _ = sender.send(CompletionUpdate {
            session_id: question.session_id,
            completion: question.completion,
            question: question.question,
            finished: true,
            items,
        });
        updates
    }

    fn poll(
        &self,
        updates: &flume::Receiver<CompletionUpdate>,
    ) -> Result<CompletionUpdate, flume::TryRecvError> {
        updates.try_recv()
    }

    /// An accepted theme stays until [`Self::finish`].
    fn tell(&self, completion: u64, event: CompletionEvent) {
        match event {
            CompletionEvent::Highlight { item } => self.highlight(completion, item.insertion),
            CompletionEvent::Accept { item } => {
                let mut previews = self.previews.lock_unpoisoned();
                if let Some(preview) = previews
                    .iter_mut()
                    .find(|preview| preview.completion == completion)
                {
                    preview.selected = item.insertion;
                }
            }
            CompletionEvent::Cancel => self.finish(completion, false),
        }
    }
}

/// Completes from a registry in this process, like a worker does.
#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::{Arc, Mutex};

    use makima_commands::{CommandRegistry, CompletionProviders, TargetHandle};
    use makima_lua::command_completions::{CommandCompletions, CompletionScene, Offer};
    use makima_lua::{CompleteParams, CompletionEvent, CompletionEventParams, CompletionUpdate};

    use super::Completer;

    pub(crate) struct RegistryCompleter {
        completions: Mutex<CommandCompletions>,
        defaults: CompletionProviders,
        cwd: Arc<str>,
        offers: (flume::Sender<Offer>, flume::Receiver<Offer>),
        asked: Mutex<Option<flume::Sender<CompletionUpdate>>>,
    }

    impl RegistryCompleter {
        pub(crate) fn new(
            registry: CommandRegistry,
            target: TargetHandle,
            defaults: CompletionProviders,
            cwd: Arc<str>,
        ) -> Self {
            Self {
                completions: Mutex::new(CommandCompletions::new(registry, target)),
                defaults,
                cwd,
                offers: flume::unbounded(),
                asked: Mutex::default(),
            }
        }
    }

    impl Completer for RegistryCompleter {
        fn ask(&self, question: CompleteParams) -> flume::Receiver<CompletionUpdate> {
            let (sender, updates) = flume::unbounded();
            let offers = self.offers.0.clone();
            let scene = CompletionScene {
                cwd: Arc::clone(&self.cwd),
                defaults: self.defaults.clone(),
                ..Default::default()
            };
            let answered = self
                .completions
                .lock()
                .unwrap()
                .ask(question, scene, move |offer| {
                    let _ = offers.send(offer);
                });
            if let Some(update) = answered {
                sender.send(update).unwrap();
            }
            *self.asked.lock().unwrap() = Some(sender);
            updates
        }

        fn poll(
            &self,
            updates: &flume::Receiver<CompletionUpdate>,
        ) -> Result<CompletionUpdate, flume::TryRecvError> {
            let mut completions = self.completions.lock().unwrap();
            let asked = self.asked.lock().unwrap();
            for offer in self.offers.1.try_iter() {
                if let Some(update) = completions.update(offer) {
                    let _ = asked.as_ref().unwrap().send(update);
                }
            }
            updates.try_recv()
        }

        fn tell(&self, completion: u64, event: CompletionEvent) {
            self.completions
                .lock()
                .unwrap()
                .tell(CompletionEventParams {
                    session_id: String::new(),
                    completion,
                    event,
                });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::InMemoryThemesProvider;

    const BASE_THEME: &str = "dracula";
    const SELECTED_THEME: &str = "tokyonight";
    const COMPLETION: u64 = 1;

    fn themes() -> ThemeCompletion {
        let themes = ThemeCompletion::new(Arc::new(InMemoryThemesProvider::bundled()));
        themes.provider.select(BASE_THEME);
        themes
    }

    fn accept_preview(themes: &ThemeCompletion, theme: &str) {
        let updates = themes.ask(CompleteParams {
            session_id: String::new(),
            completion: COMPLETION,
            question: 1,
            agent: None,
            name: "/theme".into(),
            arguments: String::new(),
            argument: String::new(),
            index: 0,
            range: 0..0,
            mode: String::new(),
        });
        let item = themes
            .poll(&updates)
            .unwrap()
            .items
            .into_iter()
            .find(|item| item.insertion == theme)
            .unwrap_or_else(|| panic!("{theme} not in completion items"));
        themes.tell(
            COMPLETION,
            CompletionEvent::Highlight { item: item.clone() },
        );
        themes.tell(COMPLETION, CompletionEvent::Accept { item });
    }

    #[test]
    fn bare_theme_invocation_reverts_stale_accepted_preview() {
        let themes = themes();
        accept_preview(&themes, SELECTED_THEME);

        // Opening the picker (empty arguments) must not commit the abandoned
        // selection.
        themes.finish(COMPLETION, false);
        assert_eq!(themes.provider.current_theme_name(), BASE_THEME);
    }

    #[test]
    fn executing_a_selection_commits_its_preview() {
        let themes = themes();
        accept_preview(&themes, SELECTED_THEME);

        themes.finish(COMPLETION, true);
        assert_eq!(themes.provider.current_theme_name(), SELECTED_THEME);
    }
}
