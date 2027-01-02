//! What plugins call who writes: each agent, with each setup that it had, for answers and for
//! thoughts. A name is asked for once the screen has something of that writer.

use std::collections::BTreeMap;

use makima_protocol::method::MESSAGE_LABEL;
use serde::Serialize;

use crate::{connection::Call, journal::Journal, wire::Setting};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Writer {
    pub(crate) agent: String,
    pub(crate) is_thinking: bool,
    /// Of its setup.
    pub(crate) generation: u64,
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum Standing {
    #[default]
    Wanted,
    Asked,
    Known,
}

#[derive(Default)]
struct Name {
    /// Stays until there is another one.
    text: Option<String>,
    standing: Standing,
}

#[derive(Default)]
pub(crate) struct Writers(BTreeMap<Writer, Name>);

/// What plugins call one agent with one setup, as far as it is known.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Names {
    pub(crate) text: Option<String>,
    pub(crate) thinking: Option<String>,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum Label {
    Assistant,
    Thinking,
}

/// In the shape of `makima_protocol::frontend::LabelParams`.
#[derive(Serialize)]
struct Params<'a> {
    label: Label,
    agent: Agent<'a>,
    model: Model<'a>,
    mode: &'a str,
    generation: u64,
}

#[derive(Serialize)]
struct Agent<'a> {
    id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent: Option<&'a str>,
}

#[derive(Serialize)]
struct Model<'a> {
    provider: &'a str,
    id: &'a str,
    thinking: Setting,
    fast: bool,
}

impl Writers {
    /// Its name, as far as it is known.
    pub(crate) fn name(&mut self, writer: Writer) -> Option<String> {
        self.0.entry(writer).or_default().text.clone()
    }

    /// For its answers and for its thoughts.
    pub(crate) fn names(&mut self, agent: &str, generation: u64) -> Names {
        let mut name = |is_thinking| {
            self.name(Writer {
                agent: agent.to_owned(),
                is_thinking,
                generation,
            })
        };
        Names {
            text: name(false),
            thinking: name(true),
        }
    }

    /// The questions to the worker, each with whom it is about.
    pub(crate) fn ask(&mut self, journal: &Journal) -> Vec<(Writer, Call)> {
        let wanted = self.0.iter_mut();
        let wanted = wanted.filter(|(_, name)| name.standing == Standing::Wanted);
        let asked = wanted.filter_map(|(writer, name)| {
            name.standing = Standing::Known;
            let (generation, config) = journal.config(&writer.agent, writer.generation)?;
            name.standing = Standing::Asked;
            let params = Params {
                label: if writer.is_thinking {
                    Label::Thinking
                } else {
                    Label::Assistant
                },
                agent: Agent {
                    id: &writer.agent,
                    name: journal.label(&writer.agent),
                    parent: journal.parent(&writer.agent),
                },
                model: Model {
                    provider: &config.model.provider,
                    id: &config.model.id,
                    thinking: Setting::of(config.thinking.as_ref()),
                    fast: config.is_fast,
                },
                mode: &config.mode.id,
                generation: *generation,
            };
            Some((writer.clone(), Call::new(MESSAGE_LABEL, &params)))
        });
        asked.collect()
    }

    /// Whether it is another one.
    pub(crate) fn answered(&mut self, writer: &Writer, text: Option<String>) -> bool {
        let Some(name) = self.0.get_mut(writer) else {
            return false;
        };
        name.standing = Standing::Known;
        let is_new = name.text != text;
        name.text = text;
        is_new
    }

    /// Plugins name them in another way now.
    pub(crate) fn changed(&mut self, is_thinking: bool) {
        let stale = self.0.iter_mut();
        for (_, name) in stale.filter(|(writer, _)| writer.is_thinking == is_thinking) {
            name.standing = Standing::Wanted;
        }
    }

    /// The link is gone, with every question.
    pub(crate) fn lost(&mut self) {
        let asked = self.0.values_mut();
        for name in asked.filter(|name| name.standing == Standing::Asked) {
            name.standing = Standing::Wanted;
        }
    }
}
