//! Feeds a script of inputs to a core and hands out what comes of each. For tests here and in the
//! shells.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::{
    Core, Effect, Input, Raw, SEED_BYTES, SaveId, Screen, Start, StreamId, Ticket, Time, Via, View,
};

const BEGIN: Time = Time(1_000_000);

/// What a script is played to: the core, or the page's `.wasm` of it.
pub trait Play {
    fn begin(start: &Start) -> Self;
    fn handle(&mut self, now: Time, input: Input) -> Vec<Effect>;
    /// What [`Ticket::find`] says to the user.
    fn ticket_problem(&mut self, text: &str, needs_relay: bool) -> Option<String>;
}

impl Play for Core {
    fn begin(start: &Start) -> Self {
        Self::new(start)
    }

    fn handle(&mut self, now: Time, input: Input) -> Vec<Effect> {
        Self::handle(self, now, input)
    }

    fn ticket_problem(&mut self, text: &str, needs_relay: bool) -> Option<String> {
        let found = Ticket::find(text, needs_relay);
        found.err().map(|problem| problem.to_string())
    }
}

pub struct Replay<C = Core> {
    core: C,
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
            seed: [0; SEED_BYTES],
            screen: Screen {
                name: "test".to_owned(),
                needs_relay: false,
                is_rich: true,
                has_milestones: false,
                appearance: Raw::default(),
                themes: Vec::new(),
                own_menus: Vec::new(),
            },
        }
    }

    #[must_use]
    pub fn new(start: Start) -> Self {
        Self::of(start)
    }
}

impl<C: Play> Replay<C> {
    /// [`Replay::new`] for whatever plays.
    #[must_use]
    pub fn of(start: Start) -> Self {
        Self {
            core: C::begin(&start),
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

    pub fn ticket_problem(&mut self, text: &str) -> Option<String> {
        let needs_relay = self.start.screen.needs_relay;
        self.core.ticket_problem(text, needs_relay)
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
        let mut core = C::begin(&self.start);
        for (now, input, effects) in &self.log {
            assert_eq!(
                &core.handle(*now, input.clone()),
                effects,
                "after {input:?}"
            );
        }
    }
}

impl Replay {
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
