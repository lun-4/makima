//! Feeds a script of inputs to a core and hands out what comes of each. For tests here and in the
//! shells.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::{Core, Effect, Input, Raw, SaveId, Screen, Start, StreamId, Time, Via, View};

const BEGIN: Time = Time(1_000_000);

pub struct Replay {
    core: Core,
    now: Time,
    start: Start,
    log: Vec<(Time, Input, Vec<Effect>)>,
}

impl Replay {
    /// A device that has nothing stored, opened with `text`.
    #[must_use]
    pub fn start(text: &str) -> Start {
        Start {
            stored: BTreeMap::new(),
            text: text.to_owned(),
            is_served: false,
            screen: Screen {
                name: "test".to_owned(),
                needs_relay: false,
                is_rich: true,
                appearance: Raw::default(),
            },
        }
    }

    #[must_use]
    pub fn new(start: Start) -> Self {
        Self {
            core: Core::new(&start),
            now: BEGIN,
            start,
            log: Vec::new(),
        }
    }

    #[must_use]
    pub fn now(&self) -> Time {
        self.now
    }

    pub fn wait(&mut self, ms: u64) {
        self.now = Time(self.now.0 + ms);
    }

    pub fn give(&mut self, input: Input) -> Vec<Effect> {
        let effects = self.core.handle(self.now, input.clone());
        self.log.push((self.now, input, effects.clone()));
        effects
    }

    /// The other end writes `message` as one line.
    pub fn says(&mut self, stream: StreamId, message: &Value) -> Vec<Effect> {
        let bytes = format!("{message}\n").into_bytes();
        self.give(Input::Received { stream, bytes })
    }

    /// Compares `script` with what comes of it.
    ///
    /// # Panics
    ///
    /// At the first input that has other effects.
    pub fn run(&mut self, script: impl IntoIterator<Item = (Input, Vec<Effect>)>) {
        for (input, expected) in script {
            assert_eq!(self.give(input.clone()), expected, "after {input:?}");
        }
    }

    /// Gives everything to a new core once more.
    ///
    /// # Panics
    ///
    /// If anything comes out differently.
    pub fn assert_same_again(&self) {
        let mut core = Core::new(&self.start);
        for (now, input, effects) in &self.log {
            assert_eq!(
                &core.handle(*now, input.clone()),
                effects,
                "after {input:?}"
            );
        }
    }

    /// The whole lines that were written to `stream`.
    #[must_use]
    pub fn written(effects: &[Effect], stream: StreamId) -> Vec<Value> {
        let bytes = effects.iter().filter_map(|effect| match effect {
            Effect::Write { stream: to, bytes } if *to == stream => Some(bytes.as_slice()),
            _ => None,
        });
        let bytes: Vec<u8> = bytes.flatten().copied().collect();
        serde_json::Deserializer::from_slice(&bytes)
            .into_iter()
            .map_while(Result::ok)
            .collect()
    }

    #[must_use]
    pub fn opened(effects: &[Effect]) -> Vec<StreamId> {
        let opened = effects.iter().filter_map(|effect| match effect {
            Effect::Open {
                stream,
                via: Via::Daemon | Via::Link(_),
            } => Some(*stream),
            _ => None,
        });
        opened.collect()
    }

    #[must_use]
    pub fn saves(effects: &[Effect]) -> Vec<(SaveId, String, Option<String>)> {
        let saves = effects.iter().filter_map(|effect| match effect {
            Effect::Save { save, slot, text } => Some((*save, slot.clone(), text.clone())),
            _ => None,
        });
        saves.collect()
    }

    #[must_use]
    pub fn views(effects: &[Effect]) -> Vec<View> {
        let shown = effects.iter().filter_map(|effect| match effect {
            Effect::Show(views) => Some(views.clone()),
            _ => None,
        });
        shown.flatten().collect()
    }
}
