//! What the core itself has open between the user and the worker, as one
//! [`Dialog`](crate::view::Dialog) at a time: going back to an earlier prompt, a plan that waits for
//! the user, a login, the MCP servers, and the prompts that were sent.
//!
//! ```text
//! Rewind: SESSION_WAKE --> REWIND --> choose -- REWIND_COMMIT --> the prompt is in the field again
//! History: STATE_GET --> remove -- STATE_SET --> ... --> choose --> the prompt is in the field
//! Plan:   it is written, and the agent rests --> shown -- PLAN_APPROVE --> the agent works
//!                  ^-- another turn ends --+-- closed --> hidden until then, or until it is wanted
//! Login:  LOGIN --> asked, answered, ... --> done, and the agent uses that provider
//! ```
//!
//! With the link, everything but the plan is gone: the worker forgets it too. Whoever closes a dialog
//! ends what the worker still does for it. A choice counts only for the dialog that it was made in.

use std::mem;

use makima_json::from_str;
use makima_protocol::method::{
    LOGIN, LOGIN_ANSWER, LOGIN_CANCEL, MCP_TOGGLE, MODELS_REFRESH, PLAN_APPROVE,
    PLAN_APPROVE_CANCEL, PLAN_EDIT, PLAN_READ, REWIND, REWIND_CANCEL, REWIND_COMMIT,
    SESSION_CONFIGURE, SESSION_PLAN, SESSION_WAKE, STATE_GET, STATE_SET,
};
use serde::Serialize;

use crate::{
    action::DialogAction,
    composer::MOST_RECALLED,
    connection::Call,
    out::{Go, Notice, Out, json, read},
    session::Word,
    values::Raw,
    view::{Dialog, DialogField, DialogKind, DialogOption, PlanChoice, PlanOffer, SessionPart},
    wire::{
        Approval, Failure, GoBack, History, HistoryEntry, HistoryOf, LoginNews, LoginNotice,
        LoginPrompt, LoginReport, ModelName, Offer, PlanEntry, PlanText, Rewound, Server,
        ServerStatus, Servers,
    },
};

const REWIND_TITLE: &str = "Go back to an earlier prompt";
const REWIND_WARNING: &str =
    "Only what the agent remembers changes. Files and tasks that run stay as they are.";
const CURRENT: &str = "Current context";
const CUT_OFF: &str = "Rewound";
const PLANNING: &str = "Planning";
const PLANNING_THREAD: &str = "Back to the {it} of the plan";
const PLANNING_WARNING: &str = "Files that changed since stay changed";
const PICTURES_ONLY: &str = "[image]";
const NOWHERE: &str = "There is no earlier prompt to go back to";
const PLAN_TITLE: &str = "The plan is complete";
const NO_PLAN: &str = "The agent has no plan here";
const EMPTY_PLAN: &str = "The plan is still empty";
const MODEL_TITLE: &str = "The model that implements the plan";
const LOGIN_TITLE: &str = "Log in";
const SERVERS_TITLE: &str = "MCP servers";
const NO_SERVERS: &str = "No MCP servers are configured.";
const HISTORY_TITLE: &str = "Prompt history";
const NO_PROMPTS: &str = "No prompts yet";
/// It goes into the history as every command that is typed, and is left out of the list.
const HISTORY_COMMAND: &str = "/history";
const UNREAD_PROMPTS: &str =
    "The prompts of that machine cannot be read here. It may run another build.";
const BETWEEN: &str = "\n\n";

/// What there is to do outside of here.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Do {
    Ask(Call, Asked),
    Tell(Call),
    /// Goes back into the field.
    /// The prompt that this agent went back to, for its field.
    Draft {
        agent: String,
        text: String,
    },
    /// The one at `at` of the prompts that were sent, the oldest first, goes into the field.
    Recall {
        listed: Vec<String>,
        at: usize,
    },
    /// The agent submitted this.
    Plan {
        agent: String,
        path: String,
        text: String,
    },
    Go(Go),
}

/// What an answer of the worker is about.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Asked {
    /// The agent takes input, so it can go back.
    Woken,
    Offered,
    /// This agent went back.
    Rewound(String),
    Plan(String),
    Approved(String),
    /// The user is done with the plan of this agent.
    Edited(String),
    /// The prompts that were sent.
    History,
    /// One of them is to be deleted.
    Removed,
    /// Only a failure is told.
    Told,
}

/// The agent on screen, with what counts for its plan.
#[derive(Clone, Default)]
pub(crate) struct Scene {
    pub(crate) agent: String,
    pub(crate) is_main: bool,
    pub(crate) is_working: bool,
    /// Where it writes its plan, in a mode for that.
    pub(crate) path: Option<String>,
    pub(crate) plan: PlanEntry,
    /// As in `provider/model`.
    pub(crate) model: String,
    /// Only while [`Dialogs::wants_models`].
    pub(crate) models: Vec<String>,
}

#[derive(Default)]
struct Plan {
    was_ready: bool,
    is_shown: bool,
    /// By itself, since the agent is done with it.
    is_raised: bool,
    /// In the turn that goes on, so the end of that turn does not offer it again.
    is_submitted: bool,
    /// Its text goes into the conversation once it is read.
    is_new: bool,
    /// The user closed it. It can be shown again.
    is_put_away: bool,
    is_parallel: bool,
    text: Option<String>,
    is_asked: bool,
    /// The number of an approval that is not answered yet.
    approval: Option<u64>,
}

enum Open {
    Rewind {
        agent: String,
        offer: Option<Offer>,
        is_committed: bool,
    },
    Login {
        number: u64,
        agent: String,
        notes: Vec<String>,
        url: Option<String>,
        asked: Option<(u64, LoginPrompt)>,
    },
    Servers,
    Model,
    /// The oldest first. `None` until the worker answers.
    History(Option<Vec<HistoryEntry>>),
}

pub(crate) struct Dialogs {
    word: Word,
    session: String,
    is_rich: bool,
    /// Of the dialog that is shown now, or next.
    id: u32,
    open: Option<Open>,
    /// By agent. There are only a few.
    plans: Vec<(String, Plan)>,
    servers: Servers,
    last_number: u64,
    scene: Scene,
    todos: Vec<Do>,
    told: Option<Dialog>,
}

/// Of every call from here.
#[derive(Default, Serialize)]
struct Params<'a> {
    session_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    incarnation: Option<&'a Raw>,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rewind: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    login: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    approval: Option<u64>,
    /// The number of one of a login.
    #[serde(skip_serializing_if = "Option::is_none")]
    question: Option<&'a Raw>,
    #[serde(skip_serializing_if = "Option::is_none")]
    answer: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    change: Option<Change<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    selection: Option<&'a Raw>,
    #[serde(skip_serializing_if = "Option::is_none")]
    clear_context: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model_picked: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parallel: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    server: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
}

/// Of `makima_protocol::config::ConfigureChange`, and of `makima_protocol::plan::PlanChange`.
#[derive(Default, Serialize)]
struct Change<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    selection: Option<&'a Raw>,
    #[serde(skip_serializing_if = "Option::is_none")]
    save: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model_picked: Option<bool>,
}

/// JSON that is as it is written here.
fn raw(text: &str) -> Raw {
    from_str(text).unwrap_or_default()
}

impl Server {
    fn is_on(&self) -> bool {
        matches!(
            self.status,
            ServerStatus::Running | ServerStatus::Connecting
        )
    }

    fn detail(&self) -> String {
        let Self {
            name,
            transport,
            tools,
            prompts,
            status,
        } = self;
        let state = match status {
            ServerStatus::Connecting => "connecting".to_owned(),
            ServerStatus::Running => {
                let counts = [(*tools, "tools"), (*prompts, "prompts")];
                let counts = counts.into_iter().filter(|(count, _)| *count > 0);
                let counts: Vec<String> = counts.map(|(n, what)| format!("{n} {what}")).collect();
                if counts.is_empty() {
                    "no capabilities".to_owned()
                } else {
                    counts.join(" · ")
                }
            }
            ServerStatus::Disabled => "disabled".to_owned(),
            ServerStatus::Failed { message } => format!("error: {message}"),
            ServerStatus::NeedsAuth => format!("needs a login: `makima mcp auth {name}`"),
            ServerStatus::Unknown => String::new(),
        };
        format!("{transport} · {state}")
    }
}

impl Offer {
    /// The newest prompt first, and the session of the plan last. Each with its place in the offer.
    fn targets(&self, word: Word) -> Vec<(usize, DialogOption)> {
        let targets = self.targets.iter().enumerate();
        let (prompts, others): (Vec<_>, Vec<_>) =
            targets.partition(|(_, target)| matches!(target, GoBack::Prompt { .. }));
        let targets = prompts.into_iter().rev().chain(others);
        let planning = word.within(PLANNING_THREAD);
        let options = targets.filter_map(|(at, target)| {
            let (label, detail, section) = match target {
                GoBack::Prompt { text, is_cut_off } => {
                    let text = text.as_deref().unwrap_or(PICTURES_ONLY);
                    let section = if *is_cut_off { CUT_OFF } else { CURRENT };
                    (text, None, section)
                }
                GoBack::Planning => (planning.as_str(), Some(PLANNING_WARNING), PLANNING),
                GoBack::Unknown => return None,
            };
            let option = DialogOption {
                label: label.to_owned(),
                detail: detail.map(str::to_owned),
                section: Some(section.to_owned()),
                is_on: None,
            };
            Some((at, option))
        });
        options.collect()
    }
}

fn option(label: impl Into<String>, detail: &str) -> DialogOption {
    DialogOption {
        label: label.into(),
        detail: (!detail.is_empty()).then(|| detail.to_owned()),
        section: None,
        is_on: None,
    }
}

/// Its first line, and how many follow.
fn entry_option(text: &str) -> DialogOption {
    let mut lines = text.lines();
    let first = lines.next().unwrap_or_default();
    let more = match lines.count() {
        0 => String::new(),
        1 => "+1 line".to_owned(),
        count => format!("+{count} lines"),
    };
    option(first, &more)
}

fn options(targets: Vec<(usize, DialogOption)>) -> Vec<DialogOption> {
    targets.into_iter().map(|(_, option)| option).collect()
}

impl Dialogs {
    /// `is_rich` as in [`Screen`](crate::Screen).
    pub(crate) fn new(session: &str, is_rich: bool, word: Word) -> Self {
        Self {
            word,
            session: session.to_owned(),
            is_rich,
            id: 0,
            open: None,
            plans: Vec::new(),
            servers: Servers::default(),
            last_number: 0,
            scene: Scene::default(),
            todos: Vec::new(),
            told: None,
        }
    }

    /// After every call.
    pub(crate) fn take_todos(&mut self) -> Vec<Do> {
        mem::take(&mut self.todos)
    }

    fn call(&self, method: &str, params: Params<'_>) -> Call {
        let session_id = &self.session;
        Call::new(
            method,
            &Params {
                session_id,
                ..params
            },
        )
    }

    fn ask(&mut self, method: &str, params: Params<'_>, about: Asked) {
        self.todos.push(Do::Ask(self.call(method, params), about));
    }

    fn tell(&mut self, method: &str, params: Params<'_>) {
        self.todos.push(Do::Tell(self.call(method, params)));
    }

    /// About the agent on screen.
    fn ask_agent(&mut self, method: &str, about: Asked) {
        self.ask_of(&self.scene.agent.clone(), method, about);
    }

    fn ask_of(&mut self, agent: &str, method: &str, about: Asked) {
        let params = Params {
            agent: Some(agent),
            ..Params::default()
        };
        self.ask(method, params, about);
    }

    /// The client picks one for each login and approval.
    fn number(&mut self) -> u64 {
        self.last_number += 1;
        self.last_number
    }

    fn open(&mut self, open: Open) {
        self.close();
        self.open = Some(open);
    }

    /// Ends what the worker still does for it.
    fn close(&mut self) {
        self.id += 1;
        let nothing = Params::default();
        match self.open.take() {
            Some(Open::Rewind {
                offer: Some(Offer { rewind, .. }),
                is_committed: false,
                ..
            }) => self.let_go(rewind),
            Some(Open::Login { number, .. }) => {
                let login = Some(number);
                self.tell(LOGIN_CANCEL, Params { login, ..nothing });
            }
            _ => {}
        }
    }

    fn let_go(&mut self, rewind: u64) {
        let params = Params {
            rewind: Some(rewind),
            ..Params::default()
        };
        self.tell(REWIND_CANCEL, params);
    }

    // Going back

    pub(crate) fn rewind(&mut self) {
        self.open(Open::Rewind {
            agent: self.scene.agent.clone(),
            offer: None,
            is_committed: false,
        });
        self.ask_agent(SESSION_WAKE, Asked::Woken);
    }

    fn offered(&mut self, out: &mut Out, new: Offer) {
        let Some(Open::Rewind { offer, .. }) = &mut self.open else {
            return self.let_go(new.rewind);
        };
        let is_empty = new.targets.is_empty();
        *offer = Some(new);
        self.id += 1;
        if is_empty {
            out.notice(NOWHERE.to_owned(), false);
            self.close();
        }
    }

    // A login

    pub(crate) fn log_in(&mut self) {
        let login = self.number();
        self.open(Open::Login {
            number: login,
            agent: self.scene.agent.clone(),
            notes: Vec::new(),
            url: None,
            asked: None,
        });
        let params = Params {
            login: Some(login),
            ..Params::default()
        };
        self.tell(LOGIN, params);
    }

    /// `LOGIN_NEWS`.
    pub(crate) fn hear_login(&mut self, out: &mut Out, LoginReport { login, news }: LoginReport) {
        let Some(Open::Login {
            number,
            agent,
            notes,
            url,
            asked,
        }) = &mut self.open
        else {
            return;
        };
        if *number != login {
            return;
        }
        let notice = match news {
            LoginNews::Asked { question, prompt } => {
                *asked = Some((question, prompt));
                self.id += 1;
                return;
            }
            LoginNews::Told { notice } => {
                let (note, link) = match notice {
                    LoginNotice::Instructions { text } => (text, None),
                    LoginNotice::DeviceCode { url, code } => {
                        (format!("Open {url} and enter the code `{code}`"), Some(url))
                    }
                    LoginNotice::OpenBrowser { url } => {
                        (format!("Go on in your browser: {url}"), Some(url))
                    }
                    LoginNotice::Unknown => return,
                };
                notes.push(note);
                // A client opens it by itself, whatever a provider sends.
                *url = link.filter(|link| is_page(link)).or(url.take());
                return;
            }
            LoginNews::Done {
                provider,
                name,
                model,
            } => {
                let agent = agent.clone();
                self.use_login(&agent, &provider, model.as_ref());
                Some((format!("Logged in: {name}"), false))
            }
            LoginNews::Failed { message } => Some((message, true)),
            LoginNews::Cancelled => None,
            LoginNews::Unknown => return,
        };
        // The worker is done with it.
        self.open = None;
        self.id += 1;
        if let Some((text, is_error)) = notice {
            out.notice(text, is_error);
        }
    }

    fn use_login(&mut self, agent: &str, provider: &str, model: Option<&Raw>) {
        const NAMED: &str = "named";
        let change = match model {
            Some(_) => Change {
                kind: "model",
                selection: model,
                save: Some(NAMED),
                ..Change::default()
            },
            None => Change {
                kind: "use_provider",
                provider: Some(provider),
                ..Change::default()
            },
        };
        let params = Params {
            agent: Some(agent),
            change: Some(change),
            ..Params::default()
        };
        self.ask(SESSION_CONFIGURE, params, Asked::Told);
        self.refresh_models();
    }

    fn refresh_models(&mut self) {
        self.tell(MODELS_REFRESH, Params::default());
    }

    // MCP servers

    /// `MCP_LIST`.
    pub(crate) fn have_servers(&mut self, servers: Servers) {
        self.servers = servers;
    }

    pub(crate) fn show_servers(&mut self) {
        self.open(Open::Servers);
    }

    // The plan

    pub(crate) fn wants_models(&self) -> bool {
        matches!(self.open, Some(Open::Model))
    }

    fn plan(&mut self) -> &mut Plan {
        self.plan_of(self.scene.agent.clone())
    }

    fn plan_of(&mut self, agent: String) -> &mut Plan {
        let place = self.plans.iter().position(|(of, _)| *of == agent);
        let place = place.unwrap_or_else(|| {
            self.plans.push((agent, Plan::default()));
            self.plans.len() - 1
        });
        &mut self.plans[place].1
    }

    /// After every input, while the link is ready.
    pub(crate) fn follow(&mut self, scene: Scene) {
        self.scene = scene;
        let has_mode = self.scene.path.is_some();
        let is_working = self.scene.is_working;
        let is_ready = has_mode && self.scene.plan.is_written && !is_working;
        let plan = self.plan();
        if is_ready != plan.was_ready {
            plan.was_ready = is_ready;
            plan.text = None;
            plan.is_asked = false;
            if !plan.is_submitted {
                plan.is_shown = is_ready;
                plan.is_raised = is_ready;
                plan.is_put_away &= !is_ready;
            }
            // What the user does in another dialog goes on in it.
            if self.open.is_none() {
                self.id += 1;
            }
        }
        self.plan().is_submitted &= has_mode && is_working;
        if !has_mode {
            let plan = self.plan();
            plan.is_shown = false;
            plan.is_put_away = false;
            if self.wants_models() {
                self.close();
            }
        }
        self.read_plan();
    }

    /// Whether there is a plan on screen that the user did not call for.
    pub(crate) fn has_raised_plan(&self) -> bool {
        let mut plans = self.plans.iter();
        let plan = plans.find(|(of, _)| *of == self.scene.agent);
        self.open.is_none() && plan.is_some_and(|(_, plan)| plan.is_shown && plan.is_raised)
    }

    fn read_plan(&mut self) {
        let plan = self.plan();
        if !plan.is_shown || mem::replace(&mut plan.is_asked, true) {
            return;
        }
        self.ask_agent(PLAN_READ, Asked::Plan(self.scene.agent.clone()));
    }

    /// Shows the plan, finished or not, or hides it.
    pub(crate) fn toggle_plan(&mut self, out: &mut Out) {
        if self.scene.path.is_none() {
            return out.notice(NO_PLAN.to_owned(), false);
        }
        let is_shown = self.plan().is_shown && self.open.is_none();
        self.close();
        let plan = self.plan();
        plan.is_shown = !is_shown;
        plan.is_put_away = is_shown;
        plan.is_raised = false;
        plan.is_asked = false;
        self.read_plan();
    }

    /// `agent` submitted it, or the one on screen. It comes up by itself, once no other dialog is
    /// open, and that of an agent behind another one once the user looks at it.
    pub(crate) fn show_plan(&mut self, out: &mut Out, agent: Option<String>) {
        let agent = agent.unwrap_or_else(|| self.scene.agent.clone());
        let is_on_screen = agent == self.scene.agent;
        if is_on_screen && self.scene.path.is_none() {
            return out.notice(NO_PLAN.to_owned(), false);
        }
        let is_working = !is_on_screen || self.scene.is_working;
        let plan = self.plan_of(agent);
        plan.is_submitted = is_working;
        plan.is_new = true;
        plan.is_put_away = false;
        plan.is_shown = true;
        plan.is_raised = true;
        plan.is_asked = false;
        if is_on_screen {
            if self.open.is_none() {
                self.id += 1;
            }
            self.read_plan();
        }
    }

    /// Whether something is above the asks and the plan.
    pub(crate) fn has_other_than_plan(&self) -> bool {
        self.open.is_some()
    }

    pub(crate) fn edit_plan(&mut self, out: &mut Out) {
        if self.scene.path.is_none() {
            return out.notice(NO_PLAN.to_owned(), false);
        }
        let agent = self.scene.agent.clone();
        self.ask_agent(PLAN_EDIT, Asked::Edited(agent));
    }

    /// The daemon runs a worker for each session, so the main agent cannot go on in a new one.
    fn plan_options(&self, plan: &Plan) -> Vec<(PlanChoice, DialogOption)> {
        let staged = staged(&self.scene.plan);
        let mut choices = vec![
            (
                PlanChoice::Refine,
                option("Refine the plan", "Go on writing to the agent"),
            ),
            (
                PlanChoice::Implement,
                option("Implement the plan", "The agent keeps what it knows"),
            ),
        ];
        if !self.scene.is_main {
            let clear = option(
                "Clear the context and implement",
                "The agent only knows the plan",
            );
            choices.push((PlanChoice::Clear, clear));
        }
        let (model, detail) = match &staged {
            Some(model) => (model, "selected"),
            None => (&self.scene.model, "current"),
        };
        choices.push((PlanChoice::Model, option(format!("Model: {model}"), detail)));
        if self.scene.plan.is_model_picked || self.scene.plan.staged.is_some() {
            let current = option("Use the current model", "");
            choices.push((PlanChoice::CurrentModel, current));
        }
        let mut parallel = option("In parallel", "Spreads the work over subagents");
        parallel.is_on = Some(plan.is_parallel);
        choices.push((PlanChoice::Parallel, parallel));
        if self.is_rich {
            choices.push((PlanChoice::Edit, option("Edit the plan", "")));
        }
        choices
    }

    fn choose_for_plan(&mut self, out: &mut Out, choice: PlanChoice) {
        match choice {
            PlanChoice::Refine => self.put_plan_away(),
            PlanChoice::Clear => self.approve(true),
            PlanChoice::Implement => self.approve(false),
            PlanChoice::Model => {
                self.open(Open::Model);
                self.refresh_models();
            }
            PlanChoice::CurrentModel => self.stage(None),
            PlanChoice::Parallel => {
                let plan = self.plan();
                plan.is_parallel = !plan.is_parallel;
            }
            PlanChoice::Edit => self.edit_plan(out),
        }
    }

    fn put_plan_away(&mut self) {
        let plan = self.plan();
        plan.is_shown = false;
        plan.is_put_away = true;
        self.id += 1;
    }

    /// Whether the agent on screen has a plan that the user put away.
    pub(crate) fn has_plan_aside(&self) -> bool {
        let mut plans = self.plans.iter();
        let plan = plans.find(|(of, _)| *of == self.scene.agent);
        self.scene.path.is_some() && plan.is_some_and(|(_, plan)| plan.is_put_away)
    }

    fn stage(&mut self, model: Option<&str>) {
        let scene = self.scene.clone();
        let named = model.and_then(|model| model.split_once('/'));
        let selection = named.map_or_else(String::new, |(provider, id)| {
            let (provider, id) = (json(&provider), json(&id));
            format!("\"provider\":{provider},\"id\":{id}")
        });
        let selection = raw(&format!("{{{selection}}}"));
        let params = Params {
            agent: Some(&scene.agent),
            path: scene.path.as_deref(),
            change: Some(Change {
                kind: "staged",
                selection: Some(&selection),
                model_picked: Some(named.is_some()),
                ..Change::default()
            }),
            ..Params::default()
        };
        self.ask(SESSION_PLAN, params, Asked::Told);
    }

    fn approve(&mut self, clear_context: bool) {
        if self.plan().approval.is_some() {
            return;
        }
        let approval = self.number();
        let plan = self.plan();
        plan.approval = Some(approval);
        let parallel = plan.is_parallel;
        let scene = self.scene.clone();
        let nothing = raw("{}");
        let params = Params {
            approval: Some(approval),
            agent: Some(&scene.agent),
            clear_context: Some(clear_context),
            selection: scene.plan.staged.as_ref().or(Some(&nothing)),
            model_picked: Some(scene.plan.is_model_picked),
            parallel: Some(parallel),
            ..Params::default()
        };
        self.ask(PLAN_APPROVE, params, Asked::Approved(scene.agent.clone()));
    }

    // The prompts that were sent

    pub(crate) fn show_history(&mut self) {
        self.open(Open::History(None));
        self.ask_history();
    }

    fn ask_history(&mut self) {
        let limit = MOST_RECALLED;
        let listed = Call::new(STATE_GET, &HistoryOf::List { limit });
        self.todos.push(Do::Ask(listed, Asked::History));
    }

    fn listed(&mut self, out: &mut Out, mut entries: Vec<HistoryEntry>) {
        let Some(Open::History(listed)) = &mut self.open else {
            return;
        };
        entries.retain(|entry| entry.text != HISTORY_COMMAND);
        if entries.is_empty() {
            out.notice(NO_PROMPTS.to_owned(), false);
            return self.close();
        }
        *listed = Some(entries);
        self.id += 1;
    }

    fn remove(&mut self, choice: usize) {
        let Some(Open::History(Some(entries))) = &mut self.open else {
            return;
        };
        let Some(at) = entries.len().checked_sub(choice + 1) else {
            return;
        };
        let HistoryEntry { id, .. } = entries.remove(at);
        let is_empty = entries.is_empty();
        let removed = Call::new(STATE_SET, &HistoryOf::Remove { id });
        self.todos.push(Do::Ask(removed, Asked::Removed));
        self.id += 1;
        if is_empty {
            self.close();
        }
    }

    /// Somebody deleted it, here or on another client.
    pub(crate) fn prompt_removed(&mut self, id: u64) {
        let Some(Open::History(Some(entries))) = &mut self.open else {
            return;
        };
        let count = entries.len();
        entries.retain(|entry| entry.id != id);
        if entries.len() == count {
            return;
        }
        self.id += 1;
        if entries.is_empty() {
            self.close();
        }
    }

    // What the worker says

    pub(crate) fn answered(
        &mut self,
        out: &mut Out,
        about: Asked,
        answer: Result<Raw, Failure>,
    ) -> Option<Notice> {
        let failed = |failure: Failure| Notice {
            text: failure.message,
            is_error: true,
            is_from_behind: false,
            is_kept: false,
        };
        let answer = match answer {
            Ok(answer) => answer,
            Err(failure) => {
                match &about {
                    Asked::Woken | Asked::Offered | Asked::Rewound(_) => {
                        // The worker let go of it.
                        if matches!(self.open, Some(Open::Rewind { .. })) {
                            self.open = None;
                            self.id += 1;
                        }
                    }
                    Asked::Approved(agent) => {
                        self.plan_of(agent.clone()).approval = None;
                    }
                    Asked::History => {
                        if matches!(self.open, Some(Open::History(_))) {
                            self.close();
                        }
                    }
                    // The prompt is still there.
                    Asked::Removed => {
                        if matches!(self.open, Some(Open::History(_))) {
                            self.ask_history();
                        }
                    }
                    Asked::Plan(_) | Asked::Told | Asked::Edited(_) => {}
                }
                return Some(failed(failure));
            }
        };
        match about {
            Asked::Woken => {
                if let Some(Open::Rewind { agent, .. }) = &self.open {
                    self.ask_of(&agent.clone(), REWIND, Asked::Offered);
                }
            }
            Asked::Offered => {
                if let Some(offer) = read(out, REWIND, &answer) {
                    self.offered(out, offer);
                }
            }
            Asked::Rewound(agent) => {
                self.open
                    .take_if(|open| matches!(open, Open::Rewind { .. }));
                self.id += 1;
                match read(out, REWIND_COMMIT, &answer) {
                    Some(Rewound::Forked { draft: text }) if !text.is_empty() => {
                        self.todos.push(Do::Draft { agent, text });
                    }
                    Some(Rewound::Planning { session }) => {
                        self.todos.push(Do::Go(Go::Session(session)));
                    }
                    _ => {}
                }
            }
            Asked::Plan(agent) => {
                let read = read::<PlanText>(out, PLAN_READ, &answer);
                let (path, text) = read
                    .map(|plan| (plan.path, plan.content))
                    .unwrap_or_default();
                let plan = self.plan_of(agent.clone());
                let is_new = mem::take(&mut plan.is_new);
                plan.text = Some(text.clone());
                if text.trim().is_empty() {
                    plan.is_shown = false;
                    out.notice(EMPTY_PLAN.to_owned(), false);
                } else if is_new {
                    self.todos.push(Do::Plan { agent, path, text });
                }
            }
            Asked::Approved(agent) => {
                let plan = self.plan_of(agent);
                plan.approval = None;
                match read(out, PLAN_APPROVE, &answer) {
                    Some(Approval::Linked { session }) => {
                        plan.is_shown = false;
                        self.todos.push(Do::Go(Go::Session(session)));
                    }
                    Some(Approval::Implementing) => plan.is_shown = false,
                    Some(Approval::Cancelled | Approval::Unknown) | None => {}
                }
                self.id += 1;
            }
            Asked::Edited(agent) => self.plan_of(agent).is_asked = false,
            Asked::History => match read(out, STATE_GET, &answer) {
                Some(History { entries }) => self.listed(out, entries),
                None if matches!(self.open, Some(Open::History(_))) => {
                    out.notice(UNREAD_PROMPTS.to_owned(), true);
                    self.close();
                }
                None => {}
            },
            Asked::Removed | Asked::Told => {}
        }
        None
    }

    pub(crate) fn is_logging_in(&self) -> bool {
        matches!(self.open, Some(Open::Login { .. }))
    }

    /// The link is gone, and the worker does nothing for this client any more.
    pub(crate) fn lost(&mut self) {
        self.open = None;
        self.id += 1;
        self.todos.clear();
        for (_, plan) in &mut self.plans {
            plan.approval = None;
            // Nobody hears any more whether the user edited it.
            plan.is_asked = false;
        }
    }

    /// There is no worker any more.
    pub(crate) fn rest(&mut self) {
        self.lost();
        self.plans.clear();
        self.servers = Servers::default();
    }

    // What the user does

    /// Whether nothing comes of it without a link. All else is lost with that but the plan, which can
    /// be put away and prepared.
    pub(crate) fn needs_the_worker(&self, id: u32, act: &DialogAction) -> bool {
        let option = match act {
            DialogAction::Choose { option } => option,
            DialogAction::Remove { .. } => return self.id == id,
            DialogAction::Write { .. } | DialogAction::Close => return false,
        };
        let plans = self.plans.iter();
        let mut plans = plans.filter(|(of, _)| *of == self.scene.agent);
        let options = plans.next().map(|(_, plan)| self.plan_options(plan));
        let choice = options.and_then(|options| Some(options.get(*option as usize)?.0));
        self.id == id && !matches!(choice, Some(PlanChoice::Refine | PlanChoice::Parallel))
    }

    pub(crate) fn act(&mut self, out: &mut Out, id: u32, act: DialogAction) {
        if self.told.is_none() || self.id != id {
            return;
        }
        match act {
            DialogAction::Close => {
                if self.open.is_some() {
                    return self.close();
                }
                let approval = self.plan().approval;
                if approval.is_some() {
                    let params = Params {
                        approval,
                        ..Params::default()
                    };
                    return self.tell(PLAN_APPROVE_CANCEL, params);
                }
                self.put_plan_away();
            }
            DialogAction::Choose { option } => self.choose(out, option as usize),
            DialogAction::Remove { option } => self.remove(option as usize),
            DialogAction::Write { text } => {
                let is_field =
                    |asked: &mut (u64, LoginPrompt)| matches!(asked.1, LoginPrompt::Input { .. });
                if let Some(Open::Login { number, asked, .. }) = &mut self.open
                    && let Some((question, _)) = asked.take_if(is_field)
                {
                    let login = *number;
                    self.reply_to_login(login, question, text.trim());
                }
            }
        }
    }

    fn reply_to_login(&mut self, login: u64, question: u64, answer: &str) {
        self.id += 1;
        let params = Params {
            login: Some(login),
            question: Some(&raw(&question.to_string())),
            answer: Some(answer),
            ..Params::default()
        };
        self.tell(LOGIN_ANSWER, params);
    }

    fn choose(&mut self, out: &mut Out, choice: usize) {
        match &mut self.open {
            None => {
                let choices = self.plan_options(&Plan::default());
                let is_free = self.plan().approval.is_none();
                if let Some((choice, _)) = choices.into_iter().nth(choice).filter(|_| is_free) {
                    self.choose_for_plan(out, choice);
                }
            }
            Some(Open::Rewind {
                agent,
                offer: Some(offer),
                is_committed,
            }) => {
                let Some((target, _)) = offer.targets(self.word).into_iter().nth(choice) else {
                    return;
                };
                if mem::replace(is_committed, true) {
                    return;
                }
                let params = Params {
                    rewind: Some(offer.rewind),
                    target: Some(target),
                    ..Params::default()
                };
                let about = Asked::Rewound(agent.clone());
                self.ask(REWIND_COMMIT, params, about);
            }
            Some(Open::Login { number, asked, .. }) => {
                let Some((question, LoginPrompt::Choice { options, .. })) = asked else {
                    return;
                };
                let Some(chosen) = options.get(choice).map(|option| option.id.clone()) else {
                    return;
                };
                let (login, question) = (*number, *question);
                *asked = None;
                self.reply_to_login(login, question, &chosen);
            }
            Some(Open::Servers) => {
                if let Some(server) = self.servers.servers.get(choice) {
                    let params = Params {
                        server: Some(&server.name),
                        enabled: Some(!server.is_on()),
                        ..Params::default()
                    };
                    let toggle = self.call(MCP_TOGGLE, params);
                    self.todos.push(Do::Tell(toggle));
                }
            }
            Some(Open::Model) => {
                if let Some(model) = self.scene.models.get(choice).cloned() {
                    self.close();
                    self.stage(Some(&model));
                }
            }
            Some(Open::History(Some(entries))) => {
                let Some(at) = entries.len().checked_sub(choice + 1) else {
                    return;
                };
                let listed = entries.iter().map(|entry| entry.text.clone()).collect();
                self.close();
                self.todos.push(Do::Recall { listed, at });
            }
            Some(Open::Rewind { .. } | Open::History(None)) => {}
        }
    }

    // What the screen has

    fn view(&self) -> Option<Dialog> {
        let dialog = |kind, title: &str| Dialog {
            id: self.id,
            kind,
            title: title.to_owned(),
            text: String::new(),
            url: None,
            field: None,
            options: Vec::new(),
            is_waiting: false,
            plan: None,
            removes: false,
        };
        let Some(open) = &self.open else {
            let mut plans = self.plans.iter();
            let plan = plans.find(|(agent, _)| *agent == self.scene.agent);
            let plan = plan.map(|(_, plan)| plan);
            let plan = plan.filter(|plan| plan.is_shown && self.scene.path.is_some())?;
            let (choices, options) = self.plan_options(plan).into_iter().unzip();
            let offer = PlanOffer {
                choices,
                model: self.scene.model.clone(),
                staged: self.scene.plan.staged.clone(),
                is_parallel: plan.is_parallel,
            };
            return Some(Dialog {
                text: plan.text.clone().unwrap_or_default(),
                options,
                is_waiting: plan.approval.is_some(),
                plan: Some(offer),
                ..dialog(DialogKind::Plan, PLAN_TITLE)
            });
        };
        Some(match open {
            Open::Rewind {
                offer,
                is_committed,
                ..
            } => Dialog {
                text: REWIND_WARNING.to_owned(),
                options: offer
                    .as_ref()
                    .map(|offer| offer.targets(self.word))
                    .map_or_else(Vec::new, options),
                is_waiting: *is_committed || offer.is_none(),
                ..dialog(DialogKind::Rewind, REWIND_TITLE)
            },
            Open::Login {
                notes, url, asked, ..
            } => {
                let mut texts = notes.clone();
                let mut shown = dialog(DialogKind::Login, LOGIN_TITLE);
                shown.url.clone_from(url);
                match asked.as_ref().map(|(_, prompt)| prompt) {
                    Some(LoginPrompt::Input {
                        prompt,
                        is_secret,
                        offered,
                    }) => {
                        shown.field = Some(DialogField {
                            prompt: prompt.clone(),
                            text: offered.clone().unwrap_or_default(),
                            is_secret: *is_secret,
                        });
                    }
                    Some(LoginPrompt::Choice { prompt, options }) => {
                        texts.push(prompt.clone());
                        let options = options.iter().map(|it| DialogOption {
                            label: it.label.clone(),
                            detail: it.detail.clone(),
                            section: it.section.clone(),
                            is_on: None,
                        });
                        shown.options = options.collect();
                    }
                    Some(LoginPrompt::Unknown) | None => shown.is_waiting = true,
                }
                shown.text = texts.join(BETWEEN);
                shown
            }
            Open::Servers => {
                let Servers {
                    servers,
                    config_error,
                } = &self.servers;
                let none = servers.is_empty().then(|| NO_SERVERS.to_owned());
                let options = servers.iter().map(|server| DialogOption {
                    is_on: Some(server.is_on()),
                    ..option(server.name.as_str(), &server.detail())
                });
                Dialog {
                    text: config_error.clone().or(none).unwrap_or_default(),
                    options: options.collect(),
                    ..dialog(DialogKind::Servers, SERVERS_TITLE)
                }
            }
            Open::Model => {
                let models = self.scene.models.iter();
                Dialog {
                    options: models.map(|model| option(model.as_str(), "")).collect(),
                    ..dialog(DialogKind::Model, MODEL_TITLE)
                }
            }
            Open::History(entries) => {
                let entries = entries.iter().flatten().rev();
                Dialog {
                    options: entries.map(|entry| entry_option(&entry.text)).collect(),
                    is_waiting: matches!(open, Open::History(None)),
                    removes: true,
                    ..dialog(DialogKind::History, HISTORY_TITLE)
                }
            }
        })
    }

    /// On a new screen, which has nothing yet.
    pub(crate) fn opens(&mut self) {
        self.told = None;
    }

    pub(crate) fn show(&mut self, parts: &mut Vec<SessionPart>) {
        let now = self.view();
        if now != self.told {
            self.told.clone_from(&now);
            parts.push(SessionPart::Dialog(now));
        }
    }
}

/// The model that the user chose for the implementation, if that is another one.
fn staged(plan: &PlanEntry) -> Option<String> {
    let model: ModelName = from_str(plan.staged.as_ref()?.text()).ok()?;
    Some(format!("{}/{}", model.provider, model.id))
}

fn is_page(url: &str) -> bool {
    ["http://", "https://"]
        .iter()
        .any(|scheme| url.starts_with(scheme))
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;

    const AGENT: &str = "agent";
    const PATH: &str = "/plans/one.md";
    const PLAN: &str = "# A plan";
    const REASON: &str = "it does not rest";

    #[test_case("https://example.com/device", true ; "a_page")]
    #[test_case("file:///etc/passwd", false ; "a_file")]
    #[test_case("steam://run/1", false ; "another_program")]
    fn only_a_page_is_opened(url: &str, opens: bool) {
        assert_eq!(is_page(url), opens);
    }

    struct User {
        dialogs: Dialogs,
        out: Out,
    }

    impl User {
        fn new() -> Self {
            let mut user = Self {
                dialogs: Dialogs::new("session", true, Word::default()),
                out: Out::default(),
            };
            user.dialogs.follow(scene(false, false));
            user
        }

        /// What the screen shows now.
        fn sees(&mut self) -> Option<Dialog> {
            self.dialogs.show(&mut Vec::new());
            self.dialogs.told.clone()
        }

        fn labels(&mut self) -> Vec<String> {
            let options = self.sees().unwrap().options.into_iter();
            options.map(|option| option.label).collect()
        }

        fn does(&mut self, act: DialogAction) {
            let id = self.sees().unwrap().id;
            self.dialogs.act(&mut self.out, id, act);
        }

        fn chooses(&mut self, label: &str) {
            let labels = self.labels();
            let option = labels.iter().position(|it| it.starts_with(label)).unwrap();
            let option = option as u32;
            self.does(DialogAction::Choose { option });
        }

        /// The methods and parameters of what the worker heard since.
        fn told(&mut self) -> Vec<(String, Value)> {
            let todos = self.dialogs.take_todos().into_iter();
            let calls = todos.filter_map(|todo| match todo {
                Do::Ask(call, _) | Do::Tell(call) => Some(call),
                Do::Draft { .. } | Do::Recall { .. } | Do::Plan { .. } | Do::Go(_) => None,
            });
            let calls = calls.map(|call| {
                let call: Value = serde_json::from_str(&format!("{{{}}}", call.text())).unwrap();
                let method = call["method"].as_str().unwrap().to_owned();
                (method, call["params"].clone())
            });
            calls.collect()
        }

        fn answer(&mut self, about: Asked, answer: Result<Value, &str>) -> Option<Notice> {
            let answer = answer.map(|it| raw(&it.to_string())).map_err(Failure::here);
            self.dialogs.answered(&mut self.out, about, answer)
        }
    }

    fn scene(is_written: bool, is_working: bool) -> Scene {
        Scene {
            agent: AGENT.to_owned(),
            is_main: true,
            is_working,
            path: Some(PATH.to_owned()),
            plan: PlanEntry {
                is_written,
                ..PlanEntry::default()
            },
            model: "mock/slow".to_owned(),
            models: vec!["mock/slow".to_owned(), "mock/a/b".to_owned()],
        }
    }

    fn offer() -> Value {
        json!({ "rewind": 7, "targets": [
            { "type": "prompt", "text": "first" },
            { "type": "prompt", "cut_off": true },
            { "type": "planning_session" },
            { "type": "from_the_future" },
        ] })
    }

    fn offered() -> User {
        let mut user = User::new();
        user.dialogs.rewind();
        assert!(user.sees().unwrap().is_waiting);
        user.answer(Asked::Woken, Ok(Value::Null));
        user.answer(Asked::Offered, Ok(offer()));
        user.told();
        user
    }

    #[test]
    fn the_newest_prompt_to_go_back_to_is_the_first() {
        let mut user = offered();
        let planning = Word::default().within(PLANNING_THREAD);
        assert_eq!(user.labels(), [PICTURES_ONLY, "first", &planning]);
        user.chooses("first");
        let commit = json!({ "session_id": "session", "rewind": 7, "target": 0 });
        assert_eq!(user.told(), [(REWIND_COMMIT.to_owned(), commit)]);
        assert!(user.sees().unwrap().is_waiting);
        let forked = json!({ "type": "forked", "draft": "first" });
        user.answer(Asked::Rewound(AGENT.to_owned()), Ok(forked));
        let todos = user.dialogs.take_todos();
        let (agent, text) = (AGENT.to_owned(), "first".to_owned());
        assert_eq!(todos, [Do::Draft { agent, text }]);
        assert_eq!(user.sees(), None);
    }

    #[test]
    fn whoever_does_not_go_back_lets_the_agent_go_on() {
        let mut user = offered();
        let id = user.sees().unwrap().id;
        user.does(DialogAction::Close);
        assert_eq!(user.told()[0].0, REWIND_CANCEL);
        assert_eq!(user.sees(), None);
        // A second tap is for nobody.
        user.dialogs.act(&mut user.out, id, DialogAction::Close);
        assert!(user.told().is_empty());
        // The offer may come after that.
        user.answer(Asked::Offered, Ok(offer()));
        assert_eq!(user.told()[0].0, REWIND_CANCEL);
    }

    #[test_case(Asked::Woken ; "to_wake_up")]
    #[test_case(Asked::Offered ; "to_go_back")]
    fn an_agent_that_refuses_closes_the_dialog(about: Asked) {
        let mut user = User::new();
        user.dialogs.rewind();
        let notice = user.answer(about, Err(REASON)).unwrap();
        assert_eq!((notice.text.as_str(), user.sees()), (REASON, None));
    }

    #[test]
    fn a_plan_is_offered_after_each_turn_that_leaves_one() {
        let mut user = User::new();
        assert_eq!(user.sees(), None);
        user.dialogs.follow(scene(true, true));
        assert_eq!(user.sees(), None);
        user.dialogs.follow(scene(true, false));
        assert_eq!(user.told()[0].0, PLAN_READ);
        let about = Asked::Plan(AGENT.to_owned());
        user.answer(about, Ok(json!({ "path": PATH, "content": PLAN })));
        assert_eq!(user.sees().unwrap().text, PLAN);
        assert!(user.dialogs.has_raised_plan());
        user.chooses("Refine");
        user.dialogs.follow(scene(true, false));
        assert_eq!(user.sees(), None);
        assert!(!user.dialogs.has_raised_plan());
        user.dialogs.toggle_plan(&mut user.out);
        assert!(user.sees().is_some());
        assert!(!user.dialogs.has_raised_plan(), "the user called for it");
        user.does(DialogAction::Close);
        user.dialogs.follow(scene(true, true));
        user.dialogs.follow(scene(true, false));
        assert!(user.sees().is_some());
    }

    #[test]
    fn a_plan_is_implemented_as_it_was_set_up() {
        let mut user = User::new();
        let mut written = scene(true, false);
        user.dialogs.follow(written.clone());
        user.chooses("Model");
        user.told();
        user.chooses("mock/a/b");
        let staged = json!({ "type": "staged", "selection": { "provider": "mock", "id": "a/b" },
            "model_picked": true });
        let (method, params) = user.told().remove(0);
        assert_eq!(
            (method.as_str(), &params["change"]),
            (SESSION_PLAN, &staged)
        );
        written.plan.staged = Some(raw(&staged["selection"].to_string()));
        written.plan.is_model_picked = true;
        user.dialogs.follow(written);
        assert!(user.labels().contains(&"Model: mock/a/b".to_owned()));
        user.chooses("In parallel");
        user.chooses("Implement");
        let (method, params) = user.told().remove(0);
        let selection = &params["selection"];
        assert_eq!(
            (method.as_str(), selection),
            (PLAN_APPROVE, &staged["selection"])
        );
        assert!(params["parallel"] == true && params["model_picked"] == true);
        assert!(user.sees().unwrap().is_waiting);
        // Nothing else counts until the worker has said something.
        user.chooses("Implement");
        assert!(user.told().is_empty());
        user.does(DialogAction::Close);
        assert_eq!(user.told()[0].0, PLAN_APPROVE_CANCEL);
        let about = Asked::Approved(AGENT.to_owned());
        user.answer(about, Ok(json!({ "type": "cancelled" })));
        assert!(!user.sees().unwrap().is_waiting);
    }

    #[test_case(true, false ; "of_the_main_one")]
    #[test_case(false, true ; "of_another_one")]
    fn only_the_context_of_a_subagent_is_cleared(is_main: bool, expected: bool) {
        let mut user = User::new();
        let mut scene = scene(true, false);
        scene.is_main = is_main;
        user.dialogs.follow(scene);
        let clears = user.labels().iter().any(|label| label.starts_with("Clear"));
        assert_eq!(clears, expected);
    }

    fn login(user: &mut User, news: &Value) {
        let report = json!({ "session_id": "session", "login": 1, "news": news });
        let report = from_str(&report.to_string()).unwrap();
        user.dialogs.hear_login(&mut user.out, report);
    }

    #[test]
    fn a_login_asks_until_it_is_done() {
        let mut user = User::new();
        user.dialogs.log_in();
        assert_eq!(user.told()[0].0, LOGIN);
        let prompt = json!({ "type": "choice", "prompt": "Provider",
            "options": [{ "id": "mock", "label": "Mock" }] });
        login(
            &mut user,
            &json!({ "type": "asked", "question": 1, "prompt": prompt }),
        );
        user.chooses("Mock");
        assert_eq!(user.told()[0].1["answer"], "mock");
        assert!(user.sees().unwrap().is_waiting);
        let notice = json!({ "type": "open_browser", "url": "https://example.test" });
        login(&mut user, &json!({ "type": "told", "notice": notice }));
        assert_eq!(
            user.sees().unwrap().url.as_deref(),
            Some("https://example.test")
        );
        let prompt = json!({ "type": "input", "prompt": "Key", "secret": true });
        login(
            &mut user,
            &json!({ "type": "asked", "question": 2, "prompt": prompt }),
        );
        assert!(user.sees().unwrap().field.unwrap().is_secret);
        user.does(DialogAction::Write {
            text: " key ".to_owned(),
        });
        let answer = user.told().remove(0).1;
        assert_eq!(
            (&answer["question"], &answer["answer"]),
            (&json!(2), &json!("key"))
        );
        let model = json!({ "provider": "mock", "id": "slow" });
        let done = json!({ "type": "done", "provider": "mock", "display_name": "Mock",
            "model": model });
        login(&mut user, &done);
        let change = json!({ "type": "model", "selection": model, "save": "named" });
        let told = user.told();
        assert_eq!(
            (told[0].0.as_str(), &told[0].1["change"]),
            (SESSION_CONFIGURE, &change)
        );
        assert_eq!((told[1].0.as_str(), user.sees()), (MODELS_REFRESH, None));
    }

    #[test]
    fn a_server_is_switched_and_the_dialog_stays() {
        let mut user = User::new();
        let server = |status: &str| {
            json!({ "name": "files", "transport": "stdio", "tools": 2, "prompts": 0,
                "status": { "type": status } })
        };
        let servers = |status| json!({ "servers": [server(status)] }).to_string();
        user.dialogs
            .have_servers(from_str(&servers("running")).unwrap());
        user.dialogs.show_servers();
        let shown = user.sees().unwrap().options.remove(0);
        assert_eq!(shown.detail.as_deref(), Some("stdio · 2 tools"));
        user.chooses("files");
        assert_eq!(
            user.told()[0].1,
            json!({ "session_id": "session", "server": "files", "enabled": false })
        );
        user.dialogs
            .have_servers(from_str(&servers("disabled")).unwrap());
        assert_eq!(user.sees().unwrap().options[0].is_on, Some(false));
    }

    #[test]
    fn a_plan_is_read_again_once_it_was_edited() {
        let mut user = User::new();
        user.dialogs.follow(scene(true, false));
        let about = Asked::Plan(AGENT.to_owned());
        user.answer(about, Ok(json!({ "path": PATH, "content": PLAN })));
        user.told();
        user.dialogs.edit_plan(&mut user.out);
        user.dialogs.follow(scene(true, false));
        let mut told = user.told();
        assert_eq!(told.remove(0).0, PLAN_EDIT);
        assert_eq!(told, [], "the user has not written yet");
        user.answer(Asked::Edited(AGENT.to_owned()), Ok(Value::Null));
        user.dialogs.follow(scene(true, false));
        assert_eq!(user.told()[0].0, PLAN_READ);
    }

    #[test]
    fn the_plan_of_an_agent_behind_another_one_waits_until_it_is_on_screen() {
        const CHILD: &str = "child";
        let mut user = User::new();
        user.dialogs
            .show_plan(&mut user.out, Some(CHILD.to_owned()));
        assert_eq!(user.sees(), None);
        assert!(user.told().is_empty());
        user.dialogs.follow(Scene {
            agent: CHILD.to_owned(),
            ..scene(false, true)
        });
        assert_eq!(user.told()[0].0, PLAN_READ);
        assert_eq!(user.sees().unwrap().kind, DialogKind::Plan);
        user.dialogs.follow(scene(false, false));
        assert_eq!(user.sees(), None);
    }

    #[test]
    fn a_plan_waits_behind_another_dialog() {
        let mut user = offered();
        user.told();
        let before = user.sees();
        user.dialogs.follow(scene(true, false));
        user.dialogs
            .show_plan(&mut user.out, Some(AGENT.to_owned()));
        assert_eq!(user.sees(), before);
        assert!(user.told().iter().all(|(method, _)| method == PLAN_READ));
        user.does(DialogAction::Close);
        assert_eq!(user.sees().unwrap().kind, DialogKind::Plan);
    }

    #[test_case(None ; "from_the_one_on_screen")]
    #[test_case(Some(AGENT) ; "by_name")]
    fn a_plan_that_the_agent_submits_comes_up_by_itself(agent: Option<&str>) {
        let mut user = User::new();
        user.dialogs.follow(scene(true, true));
        user.dialogs
            .show_plan(&mut user.out, agent.map(str::to_owned));
        assert_eq!(user.sees().unwrap().kind, DialogKind::Plan);
        assert!(user.dialogs.has_raised_plan());
        assert_eq!(user.told()[0].0, PLAN_READ);
    }

    /// Its text goes into the conversation, and not again when the form comes back.
    #[test]
    fn a_plan_that_was_submitted_is_told_once() {
        let mut user = User::new();
        user.dialogs.follow(scene(true, true));
        user.dialogs.show_plan(&mut user.out, None);
        let read = || json!({ "path": PATH, "content": PLAN });
        let plans = |user: &mut User| {
            user.answer(Asked::Plan(AGENT.to_owned()), Ok(read()));
            let todos = user.dialogs.take_todos().into_iter();
            todos.filter(|todo| matches!(todo, Do::Plan { .. })).count()
        };
        assert_eq!(plans(&mut user), 1);
        user.does(DialogAction::Close);
        assert!(user.dialogs.has_plan_aside());
        user.dialogs.toggle_plan(&mut user.out);
        assert!(!user.dialogs.has_plan_aside());
        assert_eq!(plans(&mut user), 0);
    }

    #[test]
    fn a_plan_that_was_submitted_again_is_offered_once() {
        let mut user = User::new();
        for _ in 0..2 {
            user.dialogs.follow(scene(true, true));
            assert_eq!(user.sees(), None);
            user.dialogs.show_plan(&mut user.out, None);
            assert!(user.dialogs.has_raised_plan());
            user.chooses("Refine");
            user.dialogs.follow(scene(true, false));
            assert_eq!(
                user.sees(),
                None,
                "the end of the turn does not bring it back"
            );
        }
        user.dialogs.follow(scene(true, true));
        user.dialogs.follow(scene(true, false));
        assert!(user.sees().is_some(), "nobody submitted it in this turn");
    }

    #[test]
    fn a_plan_submitted_behind_another_agent_is_there_while_its_turn_goes_on() {
        const CHILD: &str = "child";
        let child = |is_working| Scene {
            agent: CHILD.to_owned(),
            ..scene(true, is_working)
        };
        let mut user = User::new();
        user.dialogs.follow(child(false));
        user.chooses("Refine");
        user.dialogs.follow(scene(false, false));
        user.dialogs
            .show_plan(&mut user.out, Some(CHILD.to_owned()));
        user.dialogs.follow(child(true));
        assert_eq!(user.sees().unwrap().kind, DialogKind::Plan);
        user.dialogs.follow(child(false));
        assert_eq!(user.sees().unwrap().kind, DialogKind::Plan);
        user.dialogs.follow(child(true));
        assert_eq!(user.sees(), None);
    }

    #[test]
    fn a_lost_link_ends_all_but_the_plan() {
        let mut user = offered();
        user.dialogs.lost();
        assert_eq!(user.sees(), None);
        user.dialogs.follow(scene(true, false));
        user.dialogs.lost();
        user.dialogs.follow(scene(true, false));
        assert_eq!(user.sees().unwrap().kind, DialogKind::Plan);
        assert_eq!(user.told()[0].0, PLAN_READ);
    }
}
