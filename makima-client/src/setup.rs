//! Model, mode, thinking and permissions of the agent on screen, and the view that plugins get of
//! this client (`VIEWS`), which among others fills their bars.
//!
//! In: what the worker says of the setup, and what turns cost. Out:
//! [`Setup`](crate::view::Setup), and `VIEWS` whenever it is another one. Only a
//! [rich](crate::Screen::is_rich) screen tells plugins what it shows.

use std::{collections::BTreeMap, mem};

use makima_domain::{ThinkingConfig, ThinkingLevels, ThinkingRow};
use makima_json::from_str;
use makima_protocol::method::{AUTOCMD, MODELS_ASSIGN, SESSION_CONFIGURE, VIEWS};
use serde::Serialize;

use crate::{
    connection::Call,
    journal::Journal,
    out::json,
    values::Raw,
    view::{Agent, SessionPart, Setup, ThinkingChoice},
    wire::{AgentSetup, ConfigNews, Happening, ModelName, Models, Modes, SessionNews, Thinking},
};

const NOTHING_LISTED: &str = "[]";
const MAIN: &str = "Main";
const CANNOT_THINK: &str = "no";
/// Of the autocmds of plugins.
const FOCUS_CHANGED: &str = "SessionFocusChanged";

pub(crate) struct Setups {
    is_rich: bool,
    /// Of agents that run.
    configs: BTreeMap<String, Raw>,
    allows_everything: bool,
    /// Why the machine cannot save the session.
    save_error: Option<String>,
    modes: Raw,
    models: Models,
    /// Those that an agent may use, by agent, once it was on screen.
    usable: BTreeMap<String, Raw>,
    /// Of each agent, in tokens.
    windows: BTreeMap<String, u32>,
    /// While a turn runs, and more than the journal says.
    sizes: BTreeMap<String, u32>,
    /// What the screen has is not all of this.
    is_changed: bool,
    told_agent: String,
    /// In JSON, as the worker of this link knows them.
    told_views: String,
}

#[derive(Serialize)]
struct ConfigureParams<'a> {
    session_id: &'a str,
    agent: &'a str,
    change: &'a Raw,
}

#[derive(Serialize)]
struct AssignParams<'a> {
    session_id: &'a str,
    assignment: Assignment<'a>,
    assigned: bool,
}

#[derive(Serialize)]
struct Assignment<'a> {
    tier: &'a str,
    model: NamedModel<'a>,
}

#[derive(Serialize)]
struct NamedModel<'a> {
    provider: &'a str,
    id: &'a str,
}

#[derive(Serialize)]
struct Context {
    size: u32,
    window: u32,
}

/// In the shape of `makima_protocol::view::ViewSnapshot`.
#[derive(Serialize)]
struct Views<'a> {
    sessions: [SessionView<'a>; 1],
    agents: Vec<AgentView<'a>>,
}

#[derive(Serialize)]
struct SessionView<'a> {
    session_id: &'a str,
    focused: bool,
    title: &'a str,
    displayed_agent: &'a str,
    active_agent: &'a str,
    yolo: bool,
    restricted: bool,
    storage: StorageView,
    #[serde(skip_serializing_if = "Option::is_none")]
    save_error: Option<&'a str>,
    cwd: &'a str,
    chat_count: usize,
    restoring: bool,
    closed: bool,
}

#[derive(Serialize)]
struct StorageView {
    connected: bool,
}

#[derive(Serialize)]
struct AgentView<'a> {
    session_id: &'a str,
    agent: &'a str,
    name: &'a str,
    subagent: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent: Option<&'a str>,
    finished: bool,
    status: AgentStatus,
    model: ModelView,
    thinking: Thinking,
    thinking_supported: bool,
    fast: bool,
    workflow: bool,
    mode: ModeView<'a>,
    context: Context,
    #[serde(skip_serializing_if = "Option::is_none")]
    cost: Option<f64>,
    auto_scroll: bool,
    closed: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum AgentStatus {
    Idle,
    Streaming,
}

#[derive(Serialize)]
struct ModelView {
    id: String,
    switch_queued: bool,
}

#[derive(Serialize)]
struct Autocmd<'a> {
    event: &'a str,
    data: Focused<'a>,
}

#[derive(Serialize)]
struct Focused<'a> {
    session_id: &'a str,
}

#[derive(Serialize)]
struct ModeView<'a> {
    id: &'a str,
    label: &'a str,
}

impl Setups {
    /// `is_rich` as in [`Screen`](crate::Screen).
    pub(crate) fn new(is_rich: bool) -> Self {
        Self {
            is_rich,
            configs: BTreeMap::new(),
            allows_everything: false,
            save_error: None,
            modes: from_str(NOTHING_LISTED).unwrap_or_default(),
            models: Models {
                models: Vec::new(),
                limits: Vec::new(),
                tiers: None,
            },
            usable: BTreeMap::new(),
            windows: BTreeMap::new(),
            sizes: BTreeMap::new(),
            is_changed: true,
            told_agent: String::new(),
            told_views: String::new(),
        }
    }

    /// `SESSION_CONFIG`.
    pub(crate) fn configured(&mut self, news: ConfigNews) {
        let ConfigNews { agent, config } = news;
        self.is_changed = true;
        let Some(config) = config else {
            self.configs.remove(&agent);
            return;
        };
        if let Ok(AgentSetup { model, .. }) = from_str(config.text()) {
            self.windows.insert(agent.clone(), model.context_window);
        }
        self.configs.insert(agent, config);
    }

    /// `SESSION_STATE`.
    pub(crate) fn stands(&mut self, news: SessionNews) {
        self.allows_everything = news.allows_everything;
        self.save_error = news.save_error;
        self.is_changed = true;
    }

    /// `MODES_LIST`.
    pub(crate) fn have_modes(&mut self, Modes { modes }: Modes) {
        self.modes = modes;
        self.is_changed = true;
    }

    /// `MODELS_LIST`.
    pub(crate) fn have_models(&mut self, models: Models) {
        self.models = models;
        self.usable.clear();
        self.is_changed = true;
    }

    /// `SESSION_EVENT`, by `agent`.
    pub(crate) fn happened(&mut self, agent: &str, happening: &Happening) {
        let size = match happening {
            Happening::AnswerDone {
                context_size,
                context_window,
                ..
            } => {
                self.windows.insert(agent.to_owned(), *context_window);
                context_size
            }
            Happening::Compacted { context_size, .. } => context_size,
            _ => return,
        };
        self.sizes.extend(size.map(|size| (agent.to_owned(), size)));
    }

    /// The models that `agent` may use.
    /// Of its context, in tokens.
    pub(crate) fn size(&self, journal: &Journal, agent: &str) -> u32 {
        let size = self.sizes.get(agent).copied();
        size.unwrap_or_else(|| journal.context_size(agent))
    }

    pub(crate) fn models(&self, agent: &str) -> impl Iterator<Item = &ModelName> {
        let Models { models, limits, .. } = &self.models;
        let limit = limits.iter().find(|limit| limit.agent == agent);
        let models = models.iter().map(|listed| &listed.known.model);
        models.filter(move |model| limit.is_none_or(|limit| limit.models.contains(model)))
    }

    /// As in `provider/model`.
    pub(crate) fn model(&self, agent: &str) -> Option<String> {
        let ModelName { provider, id } = self.setup(agent)?.model.id;
        Some(format!("{provider}/{id}"))
    }

    #[cfg(any(test, feature = "saved"))]
    pub(crate) fn config(&self, agent: &str) -> Option<&Raw> {
        self.configs.get(agent)
    }

    fn setup(&self, agent: &str) -> Option<AgentSetup> {
        from_str(self.configs.get(agent)?.text()).ok()
    }

    /// Tells the plugins of the session that it is in front, once per opening, as the makima TUI does.
    pub(crate) fn front(&self, session: &str) -> Option<Call> {
        let focused = Autocmd {
            event: FOCUS_CHANGED,
            data: Focused {
                session_id: session,
            },
        };
        self.told_views
            .is_empty()
            .then(|| Call::new(AUTOCMD, &focused))
    }

    /// On a new screen, which has nothing yet. The session is in front again.
    pub(crate) fn opens(&mut self) {
        self.told_views.clear();
        self.is_changed = true;
    }

    /// The link is gone, and the next worker knows nothing of this client.
    pub(crate) fn lost(&mut self) {
        self.told_views.clear();
        // The journal may have more by the time it is back.
        self.sizes.clear();
    }

    /// What the user changes, in the shape of `makima_protocol::config::ConfigureChange`.
    pub(crate) fn configure(session: &str, agent: &str, change: &Raw) -> Call {
        let params = ConfigureParams {
            session_id: session,
            agent,
            change,
        };
        Call::new(SESSION_CONFIGURE, &params)
    }

    /// Whether `model`, as in `provider/model`, is one of the tier.
    pub(crate) fn assign(
        session: &str,
        model: &str,
        tier: &str,
        is_assigned: bool,
    ) -> Option<Call> {
        let (provider, id) = model.split_once('/')?;
        let params = AssignParams {
            session_id: session,
            assignment: Assignment {
                tier,
                model: NamedModel { provider, id },
            },
            assigned: is_assigned,
        };
        Some(Call::new(MODELS_ASSIGN, &params))
    }

    /// A notice to the worker if plugins would see something else than before. For after every
    /// input, while the link is ready. `shown` is on screen.
    pub(crate) fn views(
        &mut self,
        session: &str,
        journal: &Journal,
        shown: &str,
        is_working: impl Fn(&str) -> bool,
    ) -> Option<Call> {
        let root = journal.root().filter(|_| self.is_rich)?;
        let AgentSetup { cwd, .. } = self.setup(root)?;
        let mut known = journal.agents();
        // The main agent is there before anybody says something.
        if known.iter().all(|agent| agent.id != root) {
            known.insert(
                0,
                Agent {
                    id: root.to_owned(),
                    name: String::new(),
                },
            );
        }
        let shown = if shown.is_empty() { root } else { shown };
        let setups = known.iter().filter_map(|agent| {
            let is_main = agent.id == root;
            Some((agent, is_main, self.setup(&agent.id)?))
        });
        let setups: Vec<_> = setups.collect();
        let agents = setups.iter().map(|(agent, is_main, setup)| {
            let id = agent.id.as_str();
            let is_working = is_working(id);
            let AgentSetup {
                model,
                settings,
                has_workflow,
                mode,
                ..
            } = setup;
            AgentView {
                session_id: session,
                agent: id,
                name: match agent.name.as_str() {
                    _ if *is_main => MAIN,
                    "" => id,
                    name => name,
                },
                subagent: !is_main,
                parent: journal.parent(id),
                finished: !is_main && !is_working,
                status: if is_working {
                    AgentStatus::Streaming
                } else {
                    AgentStatus::Idle
                },
                model: ModelView {
                    id: format!("{}/{}", model.id.provider, model.id.id),
                    switch_queued: false,
                },
                thinking: settings.thinking.thinking(),
                thinking_supported: model.thinking.as_ref().is_some_and(|it| it != CANNOT_THINK),
                fast: settings.is_fast,
                workflow: *has_workflow,
                mode: ModeView {
                    id: &mode.id,
                    label: mode.label.as_ref().unwrap_or(&mode.id),
                },
                context: Context {
                    size: self.size(journal, id),
                    window: self.windows.get(id).copied().unwrap_or_default(),
                },
                // Nothing says what one of them cost.
                cost: journal.cost().filter(|_| *is_main),
                auto_scroll: true,
                closed: false,
            }
        });
        let session = SessionView {
            session_id: session,
            focused: true,
            title: journal.title().unwrap_or_default(),
            displayed_agent: shown,
            active_agent: shown,
            yolo: self.allows_everything,
            restricted: false,
            storage: StorageView { connected: true },
            save_error: self.save_error.as_deref(),
            cwd: &cwd,
            chat_count: known.len(),
            restoring: false,
            closed: false,
        };
        let views = Views {
            sessions: [session],
            agents: agents.collect(),
        };
        let text = json(&views);
        let is_new = mem::replace(&mut self.told_views, text.clone()) != text;
        is_new.then(|| Call::new(VIEWS, &views))
    }

    /// How `agent`, which is on screen, is set up, if that is not what the screen has.
    pub(crate) fn show(&mut self, agent: &str, parts: &mut Vec<SessionPart>) {
        if self.told_agent == agent && !mem::take(&mut self.is_changed) {
            return;
        }
        self.is_changed = false;
        agent.clone_into(&mut self.told_agent);
        let thinking = self.setup(agent).map(|setup| thinking_of(&setup));
        let thinking = thinking.unwrap_or_default();
        let Models {
            models,
            limits,
            tiers,
        } = &self.models;
        let usable = self.usable.entry(agent.to_owned()).or_insert_with(|| {
            let limit = limits.iter().find(|limit| limit.agent == agent);
            let models = models.iter().filter(|listed| {
                limit.is_none_or(|limit| limit.models.contains(&listed.known.model))
            });
            let models: Vec<&Raw> = models.map(|listed| &listed.raw).collect();
            from_str(&json(&models)).unwrap_or_default()
        });
        let setup = Setup {
            config: self.configs.get(agent).cloned(),
            thinking,
            allows_everything: self.allows_everything,
            modes: self.modes.clone(),
            models: usable.clone(),
            tiers: tiers
                .clone()
                .or_else(|| from_str(NOTHING_LISTED).ok())
                .unwrap_or_default(),
        };
        parts.push(SessionPart::Setup(setup));
    }
}

/// The settings that the model has, and the one that it holds.
fn thinking_of(
    AgentSetup {
        model, settings, ..
    }: &AgentSetup,
) -> Vec<ThinkingChoice> {
    let levels: Option<ThinkingLevels> = model.thinking_levels.as_ref().map(Into::into);
    let held = settings.thinking.config();
    let choices = ThinkingRow::choices(levels.as_ref(), held).into_iter();
    let choices = choices.map(|(setting, label)| ThinkingChoice {
        setting: from_str(&match setting {
            ThinkingConfig::Budget(tokens) => json(&tokens),
            named => json(&named.to_string()),
        })
        .unwrap_or_default(),
        label,
        is_chosen: setting == held,
    });
    choices.collect()
}

#[cfg(test)]
mod tests {
    use makima_domain::ModelId;
    use makima_protocol::{
        model::{AgentModels, ModelEntry, ModelList},
        view::{AgentStatus as Shown, ViewSnapshot},
    };
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::out::Out;

    const SESSION: &str = "session";
    const AGENT: &str = "CiM7WjYTqWDzhkpJRaNin";
    const OTHER: &str = "CiM72kr4c6mc7jweUKkGA";
    const TITLE: &str = "a title";

    fn known<T: for<'json> makima_json::FromJson<'json>>(value: &Value) -> T {
        from_str(&value.to_string()).unwrap()
    }

    fn journal() -> Journal {
        let mut journal = Journal::default();
        for record in [
            json!({ "t": "agent", "d": { "id": AGENT } }),
            json!({ "t": "title", "title": TITLE }),
        ] {
            journal.read(&mut Out::default(), &record.to_string());
        }
        journal
    }

    fn config(agent: &str, thinking: &Value) -> ConfigNews {
        let model = json!({ "id": { "provider": "mock", "id": "slow" }, "context_window": 128, "thinking": "yes", "vision": false });
        let config = json!({ "generation": 0, "model": model, "settings": { "thinking": thinking, "fast": true },
            "workflow": false, "mode": { "id": "build", "label": "[BUILD]" }, "cwd": "/tmp" });
        known(&json!({ "session_id": SESSION, "agent": agent, "config": config }))
    }

    fn setups(is_rich: bool, thinking: &Value) -> Setups {
        let mut setups = Setups::new(is_rich);
        setups.configured(config(AGENT, thinking));
        setups
    }

    fn shown(setups: &mut Setups, agent: &str) -> Option<Setup> {
        let mut parts = Vec::new();
        setups.show(agent, &mut parts);
        parts.pop().map(|part| match part {
            SessionPart::Setup(setup) => setup,
            other => panic!("{other:?}"),
        })
    }

    /// As the worker reads it.
    fn views(setups: &Setups) -> ViewSnapshot {
        serde_json::from_str(&setups.told_views).unwrap()
    }

    #[test_case(&json!("off"), ThinkingConfig::Off ; "off")]
    #[test_case(&json!("adaptive"), ThinkingConfig::Adaptive ; "adaptive")]
    #[test_case(&json!("high"), ThinkingConfig::Effort(makima_domain::Effort::High) ; "a_level")]
    #[test_case(&json!(7), ThinkingConfig::Budget(7) ; "a_budget")]
    fn plugins_see_how_the_main_agent_thinks(setting: &Value, expected: ThinkingConfig) {
        let mut setups = setups(true, setting);
        assert!(setups.views(SESSION, &journal(), AGENT, |_| true).is_some());
        let ViewSnapshot { sessions, agents } = views(&setups);
        assert_eq!(agents[0].thinking, expected);
        assert_eq!(agents[0].status, Shown::Streaming);
        assert_eq!(agents[0].model.id, "mock/slow");
        assert_eq!(
            (sessions[0].title.as_str(), sessions[0].cwd.as_str()),
            (TITLE, "/tmp")
        );
    }

    #[test]
    fn plugins_hear_only_what_is_new_and_all_of_it_on_a_new_link() {
        let (mut setups, mut journal) = (setups(true, &json!("off")), journal());
        assert!(setups.views(SESSION, &journal, AGENT, |_| false).is_some());
        assert_eq!(setups.views(SESSION, &journal, AGENT, |_| false), None);
        let done = known(
            &json!({ "type": "turn_complete", "context_size": 5, "context_window": 200, "cost": 0.25 }),
        );
        setups.happened(AGENT, &done);
        journal.read(
            &mut Out::default(),
            &spent("usage", &[0.25, 0.5]).to_string(),
        );
        assert!(setups.views(SESSION, &journal, AGENT, |_| false).is_some());
        let agent = views(&setups).agents.remove(0);
        assert_eq!((agent.context.size, agent.context.window), (5, 200));
        assert_eq!(agent.cost, Some(0.75));
        setups.stands(known(&json!({ "yolo": false, "save_error": TITLE })));
        assert!(setups.views(SESSION, &journal, AGENT, |_| false).is_some());
        let session = views(&setups).sessions.remove(0);
        assert_eq!(session.save_error.as_deref(), Some(TITLE));
        setups.lost();
        assert!(setups.views(SESSION, &journal, AGENT, |_| false).is_some());
    }

    fn spent(kind: &str, costs: &[f64]) -> Value {
        let models = costs.iter().enumerate().map(|(index, cost)| {
            json!({ "provider": "mock", "id": index.to_string(), "input": 1, "output": 1, "cost": cost })
        });
        json!({ "t": kind, "token_usage": {}, "usage_by_model": models.collect::<Vec<_>>(),
            "context_size": 7, "title": TITLE })
    }

    /// No event says again what was before.
    #[test]
    fn a_session_that_is_opened_again_has_what_it_cost() {
        let (mut setups, mut journal) = (setups(true, &json!("off")), journal());
        let mut reads = |record: &Value| {
            journal.read(&mut Out::default(), &record.to_string());
            setups.views(SESSION, &journal, AGENT, |_| false);
            let agent = views(&setups).agents.remove(0);
            (agent.context.size, agent.cost)
        };
        assert_eq!(reads(&spent("meta", &[0.25])), (7, Some(0.25)));
        assert_eq!(reads(&spent("usage", &[0.25, 0.5])).1, Some(0.75));
        let turn = |agent: &str, size: u32| {
            let outcome = json!({ "turn_id": "turn", "context_size": size });
            let change = json!({ "kind": "turn", "result": { "outcome": outcome } });
            json!({ "t": "state", "d": { "agent": agent, "generation": 0, "change": change } })
        };
        assert_eq!(reads(&turn(AGENT, 9)).0, 9);
        assert_eq!(reads(&turn(OTHER, 11)).0, 9);
    }

    /// So that the path to the agent on screen can be shown, and who works.
    #[test]
    fn plugins_see_every_agent_and_which_one_is_on_screen() {
        let (mut setups, mut journal) = (setups(true, &json!("off")), journal());
        setups.configured(config(OTHER, &json!("off")));
        for record in [
            json!({ "t": "agent", "d": { "id": OTHER, "parent": AGENT, "label": "scout" } }),
            json!({ "t": "msg", "id": "1", "agent": OTHER,
                "d": { "role": "user", "content": [{ "type": "text", "text": TITLE }] } }),
        ] {
            journal.read(&mut Out::default(), &record.to_string());
        }
        let done = json!({ "type": "turn_complete", "context_size": 5, "context_window": 200 });
        setups.happened(OTHER, &known(&done));
        setups.views(SESSION, &journal, OTHER, |agent| agent == OTHER);
        let ViewSnapshot { sessions, agents } = views(&setups);
        let session = &sessions[0];
        assert_eq!(session.active_agent, OTHER.parse().ok());
        assert_eq!(session.displayed_agent, session.active_agent);
        assert_eq!(session.chat_count, 2);
        let [main, scout] = agents.as_slice() else {
            panic!("{agents:?}");
        };
        assert_eq!((main.name.as_str(), main.parent), (MAIN, None));
        assert_eq!(main.status, Shown::Idle);
        assert_eq!(
            (scout.name.as_str(), scout.parent),
            ("scout", Some(main.agent))
        );
        assert_eq!(scout.status, Shown::Streaming);
        assert_eq!((scout.context.size, scout.context.window), (5, 200));
    }

    #[test]
    fn a_plain_screen_tells_plugins_nothing() {
        let mut setups = setups(false, &json!("off"));
        assert_eq!(setups.views(SESSION, &journal(), AGENT, |_| false), None);
    }

    #[test]
    fn the_setup_of_the_agent_on_screen_is_shown() {
        let mut setups = setups(false, &json!("off"));
        setups.stands(known(&json!({ "yolo": true })));
        let modes = json!([{ "id": "build", "label": "[BUILD]" }]);
        setups.have_modes(known(&json!({ "modes": modes })));
        let setup = shown(&mut setups, AGENT).unwrap();
        assert!(setup.allows_everything && setup.config.is_some());
        assert_eq!(setup.modes, known(&modes));
        assert_eq!(setup.models.text(), NOTHING_LISTED);
        assert_eq!(shown(&mut setups, AGENT), None);
        assert_eq!(shown(&mut setups, OTHER).unwrap().config, None);
        let gone = json!({ "session_id": SESSION, "agent": AGENT });
        setups.configured(known(&gone));
        assert_eq!(shown(&mut setups, AGENT).unwrap().config, None);
    }

    #[test]
    fn an_agent_has_only_the_models_that_it_may_use() {
        let model = |id: &str| ModelId::new("mock", id);
        let entry = |id: &str| ModelEntry {
            model: model(id),
            provider_name: "Mock".to_owned(),
            tier: None,
            free: false,
            vision: true,
            recent: false,
        };
        let list = ModelList {
            session_id: SESSION.to_owned(),
            models: vec![entry("slow"), entry("fast")],
            limits: vec![AgentModels {
                agent: OTHER.parse().unwrap(),
                models: vec![model("fast")],
            }],
            assigned: Vec::new(),
        };
        let mut setups = Setups::new(false);
        setups.have_models(from_str(&json(&list)).unwrap());
        for (agent, expected) in [(AGENT, &list.models[..]), (OTHER, &list.models[1..])] {
            let models = shown(&mut setups, agent).unwrap().models;
            let models: Vec<ModelEntry> = serde_json::from_str(models.text()).unwrap();
            assert_eq!(models, expected);
        }
    }

    #[test]
    fn a_change_goes_to_the_agent() {
        use makima_protocol::config::{ConfigureChange, ConfigureParams as Params};
        let change = ConfigureChange::Yolo {
            enabled: Some(true),
        };
        let raw = from_str(&json(&change)).unwrap();
        let params = Params {
            session_id: SESSION.to_owned(),
            agent: AGENT.parse().unwrap(),
            incarnation: None,
            change,
        };
        let expected = Call::new(SESSION_CONFIGURE, &params);
        assert_eq!(Setups::configure(SESSION, AGENT, &raw), expected);
    }
}
