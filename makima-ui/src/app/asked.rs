//! What agents and plugins ask the user in a tab: one thing at a time, in the order in which it came.
//!
//! The first is in the prompt, the form or the window that it needs, also while nobody sees it. When it
//! shows and takes an answer is up to [`Attention`], and who has the keys to [`OnTop`], both as in ukai.
//! [`App::follow_asks`] brings all of that up to date.

use std::collections::VecDeque;
use std::mem;
use std::sync::Arc;
use std::time::Duration;
#[cfg(not(test))]
use std::time::Instant;

use crossterm::event::{KeyCode, KeyEvent};
use makima_agent::SharedBuf;
use makima_client::view::Answers;
use makima_client::{Attention, Raised, Time};
use makima_config::ToolKey;
use makima_lua::{AnswerKey, FloatConfig, Split, WinCommand, WinEvent};

use super::mode::PlanTrigger;
use super::{App, OpenQuestion};
use crate::click::PickerId;
use crate::components::Overlay;
use crate::components::front::{Front, Kind, OnTop};
use crate::components::permission_prompt::Asker;
use crate::repaint::{Cadence, Dirty};

pub(super) enum Demand {
    Permission {
        ask: AnswerKey,
        tool: ToolKey,
        scopes: Vec<String>,
    },
    Question(Box<OpenQuestion>),
    /// A plugin asks in a window of its own.
    Window,
}

impl Demand {
    fn ask(&self) -> Option<AnswerKey> {
        match self {
            Self::Permission { ask, .. } => Some(*ask),
            Self::Question(question) => Some(question.ask),
            Self::Window => None,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum First {
    Asked(AnswerKey),
    Window(u32),
}

/// What lies above a session but for a menu. The later ones are drawn below the earlier ones.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Over {
    Rewinding,
    Help,
    Image,
    Picker(PickerId),
}

pub(super) struct Asks {
    /// All but the first.
    pub(super) waiting: VecDeque<Demand>,
    /// The first is in this window of a plugin.
    window: Option<u32>,
    /// The user put it off, until the next message.
    put_off: Option<First>,
    /// The user heard nothing of the first yet.
    is_new: bool,
    attention: Attention,
    was_covered: bool,
    /// Another tab is on screen.
    is_behind: bool,
    #[cfg(not(test))]
    began: Instant,
    /// Time passes in tests only when they say so.
    #[cfg(test)]
    passed: Duration,
}

impl Default for Asks {
    fn default() -> Self {
        Self {
            waiting: VecDeque::new(),
            window: None,
            put_off: None,
            is_new: false,
            attention: Attention::default(),
            was_covered: false,
            is_behind: false,
            #[cfg(not(test))]
            began: Instant::now(),
            #[cfg(test)]
            passed: Duration::ZERO,
        }
    }
}

impl Asks {
    fn now(&self) -> Time {
        Time::default().after(self.passed())
    }

    #[cfg(not(test))]
    fn passed(&self) -> Duration {
        self.began.elapsed()
    }

    #[cfg(test)]
    fn passed(&self) -> Duration {
        self.passed
    }

    #[cfg(test)]
    pub(super) fn pass(&mut self, time: Duration) {
        self.passed += time;
    }
}

/// Whether this key writes or takes away a letter.
fn writes(key: KeyEvent) -> bool {
    matches!(
        key.code,
        KeyCode::Char(_) | KeyCode::Backspace | KeyCode::Delete
    )
}

impl App {
    fn first(&self) -> Option<First> {
        let question = self.question.as_ref().map(|question| question.ask);
        let asked = self.permission_prompt.answer_key().or(question);
        let window = self.asks.window.map(First::Window);
        asked.map(First::Asked).or(window)
    }

    pub(super) fn ask_user(&mut self, demand: Demand) {
        self.asks.waiting.push_back(demand);
        self.update_asks();
    }

    fn load_first(&mut self) {
        let open = self.screen.floats.form();
        self.asks.window.take_if(|window| open != Some(*window));
        while self.first().is_none()
            && let Some(demand) = self.asks.waiting.pop_front()
        {
            self.asks.is_new = true;
            match demand {
                Demand::Permission { ask, tool, scopes } => {
                    self.permission_prompt.open_request(ask, tool, scopes);
                }
                Demand::Question(question) => self.question = Some(question),
                // It may be closed by now.
                Demand::Window => self.asks.window = open,
            }
        }
        let first = self.first();
        self.asks.put_off.take_if(|put_off| first != Some(*put_off));
    }

    /// After everything that may have changed something.
    pub(crate) fn follow_asks(&mut self) -> Dirty {
        let before = (self.first(), self.asks.attention.answers());
        self.load_first();
        let now = self.asks.now();
        self.raise(now);
        self.asks.attention.late(now);
        if self.shown().is_some() && mem::take(&mut self.asks.is_new) {
            self.announce();
            // The plan may have gone with that.
            self.raise(now);
        }
        self.focus_first();
        let closed = self.close_stale_completion();
        Dirty::from(closed || before != (self.first(), self.asks.attention.answers()))
    }

    pub(super) fn update_asks(&mut self) {
        let dirty = self.follow_asks();
        self.pending_dirty |= dirty;
    }

    fn raise(&mut self, now: Time) {
        let is_covered = self.asks.is_behind || self.on_top().is_covered();
        if mem::replace(&mut self.asks.was_covered, is_covered) && !is_covered {
            self.screen.pause_enter();
        }
        let first = self.first().filter(|_| self.asks.put_off.is_none());
        let raised = Raised {
            ask: first.map(|first| match first {
                First::Asked(ask) => ask.ask_id.to_string(),
                First::Window(window) => window.to_string(),
            }),
            has_plan: self.plan_is_open() && self.plan_form.came_up(),
            is_covered,
        };
        self.asks.attention.raise(now, raised);
    }

    fn announce(&mut self) {
        let bell = &self.ui_config.bell;
        let (is_question, rings) = match self.asked() {
            Some(Kind::Permission) => (false, bell.permission),
            Some(Kind::Question) => (true, bell.ask),
            None => return,
        };
        self.pending_bell |= rings;
        if is_question {
            self.transition_plan(PlanTrigger::InteractivePrompt);
        }
    }

    /// The window of a plugin that asks has the focus as long as it gets the keys, but never takes it from
    /// a popup.
    fn focus_first(&mut self) {
        let takes_keys = self.question_window_active() && self.takes_answers();
        let floats = &mut self.screen.floats;
        if !takes_keys && floats.focused_form().is_some() {
            floats.release_focus();
        } else if takes_keys && !floats.is_focused() {
            floats.focus_input_window();
        }
    }

    /// The first, unless the user put it off.
    fn asked(&self) -> Option<Kind> {
        let first = self.first().filter(|_| self.asks.put_off.is_none())?;
        Some(match first {
            First::Asked(_) if self.question.is_none() => Kind::Permission,
            First::Asked(_) | First::Window(_) => Kind::Question,
        })
    }

    /// The same, once it is on screen. It may lie below something.
    fn shown(&self) -> Option<Kind> {
        self.asked().filter(|_| !self.waits_for_a_pause())
    }

    fn takes_answers(&self) -> bool {
        self.asks.attention.answers() == Answers::Taken
    }

    fn waits_for_a_pause(&self) -> bool {
        self.asks.attention.answers() == Answers::Writing
    }

    /// Something that is asked shows once the user stops writing.
    pub(super) fn holds_back(&self) -> bool {
        self.waits_for_a_pause() && (self.asked().is_some() || self.plan_is_open())
    }

    /// What is asked is on screen, and counts in a moment.
    pub(super) fn answers_soon(&self) -> bool {
        self.asks.attention.answers() == Answers::Early
    }

    pub(super) fn plan_is_open(&self) -> bool {
        self.focused_plan_path().is_some() && self.plan_form.is_visible()
    }

    pub(super) fn plan_form_active(&self) -> bool {
        self.plan_is_open() && !self.waits_for_a_pause()
    }

    pub(super) fn over(&self) -> Option<Over> {
        if self.phase.is_rewinding() {
            return Some(Over::Rewinding);
        }
        if self.image_viewer.is_open() {
            return Some(Over::Image);
        }
        if self.help_modal.is_open() {
            return Some(Over::Help);
        }
        let mut pickers = PickerId::DRAW_ORDER.into_iter().rev();
        let open = pickers.find(|id| self.picker(*id).is_open());
        open.map(Over::Picker)
    }

    fn on_top(&self) -> OnTop<Over> {
        OnTop {
            menu: self.screen.menu.is_open(),
            above: self.over(),
            ask: self.asked(),
            popup: self.screen.floats.popup_focused(),
            window: self.screen.floats.is_focused(),
            plan: self.plan_is_open(),
            takes_answers: self.takes_answers(),
        }
    }

    pub(super) fn front(&self) -> Front<Over> {
        self.on_top().front()
    }

    /// Whether a click on what is asked counts.
    pub(super) fn takes_click_on(&self, kind: Kind) -> bool {
        self.asked() == Some(kind) && self.takes_answers()
    }

    pub(super) fn is_enter_early(&mut self, key: KeyEvent) -> bool {
        let is_asked = self.shown().is_some() || self.plan_is_open();
        let takes_answers = self.takes_answers();
        is_asked && !self.on_top().is_covered() && self.screen.is_enter_early(key, takes_answers)
    }

    pub(super) fn is_enter_of_a_box(&mut self, key: KeyEvent) -> bool {
        let front = self.front();
        self.screen.is_enter_of_a_box(key, &front)
    }

    /// The user writes, in the field or in a window.
    pub(super) fn wrote(&mut self) {
        let now = self.asks.now();
        self.asks.attention.wrote(now);
    }

    pub(super) fn wrote_in_window(&mut self, key: KeyEvent) {
        if writes(key) {
            self.wrote();
        }
    }

    /// The message is away, or the user wants to answer now.
    pub(super) fn turn_to_asks(&mut self) {
        if self.asks.put_off.take().is_some() {
            self.asks.is_new = true;
        }
        let now = self.asks.now();
        self.asks.attention.sent(now);
    }

    /// Alt+M: the user writes first, or answers after all.
    pub(super) fn toggle_put_off(&mut self) {
        if self.asks.put_off.is_some() {
            self.turn_to_asks();
        } else {
            self.asks.put_off = self.first();
        }
        self.update_asks();
    }

    pub(crate) fn is_put_off(&self) -> bool {
        self.asks.put_off.is_some()
    }

    /// Whether another tab is on screen. Once it is this one, all that is asked comes up anew.
    pub(crate) fn set_behind(&mut self, is_behind: bool) {
        if mem::replace(&mut self.asks.is_behind, is_behind) != is_behind {
            self.update_asks();
        }
    }

    pub(crate) fn permission_active(&self) -> bool {
        self.shown() == Some(Kind::Permission)
    }

    pub(crate) fn question_active(&self) -> bool {
        self.shown() == Some(Kind::Question)
    }

    /// The `question` tool's form is on screen, in place of the input box.
    pub(crate) fn form_active(&self) -> bool {
        self.question_active() && self.question.is_some()
    }

    /// The same for the window of a plugin, which is below.
    fn question_window_active(&self) -> bool {
        self.question_active() && self.question.is_none()
    }

    /// A plugin's own window waits for the user.
    pub(crate) fn asks_in_window(&self) -> bool {
        self.asks.window.is_some() && !self.is_put_off()
    }

    /// The keys go to a popup before a question.
    pub(crate) fn question_waits(&self) -> bool {
        self.question_active() && self.screen.floats.popup_focused()
    }

    /// The window of a plugin is there and must not show.
    pub(super) fn below_input_hidden(&self) -> bool {
        self.screen.floats.below_is_input() && !self.question_window_active()
    }

    /// The agent behind the open permission prompt, unless its chat is the one
    /// on screen.
    pub(super) fn permission_asker(&self) -> Option<Asker> {
        let chat = self.chat_of(self.permission_prompt.answer_key()?.agent_id)?;
        (chat != self.resolve_render_chat()).then(|| Asker {
            name: self.chats[chat].name.clone(),
            named_by_model: chat != 0,
        })
    }

    /// Nobody waits for the user to answer {ask} any more. Gives whether it was still open.
    pub(super) fn drop_ask(&mut self, ask: AnswerKey) -> bool {
        self.pending_auth.retain(|pending| *pending != ask);
        let before = self.asks.waiting.len();
        self.asks.waiting.retain(|demand| demand.ask() != Some(ask));
        let mut was_open = self.asks.waiting.len() < before;
        if self.first() == Some(First::Asked(ask)) {
            self.permission_prompt.close();
            self.question = None;
            was_open = true;
        }
        self.pending_dirty |= Dirty::YES;
        self.update_asks();
        was_open
    }

    /// Nobody is there to take an answer. The agents ask again once the session
    /// goes on.
    pub(super) fn close_asks(&mut self) {
        let waiting = self.asks.waiting.iter().filter_map(Demand::ask);
        let first = match self.first() {
            Some(First::Asked(ask)) => Some(ask),
            _ => None,
        };
        let asks: Vec<_> = waiting.chain(first).collect();
        for ask in asks {
            self.drop_ask(ask);
        }
    }

    /// Windows of plugins close with a stop. What an agent asks goes once its agent gave it up, and the
    /// children still wait for their answers.
    pub(super) fn forget_windows(&mut self) {
        self.asks.waiting.retain(|demand| demand.ask().is_some());
        self.update_asks();
    }

    pub(crate) fn handle_open_win(
        &mut self,
        buf: Arc<SharedBuf>,
        config: FloatConfig,
        focus: bool,
        event_tx: flume::Sender<WinEvent>,
        cmd_rx: flume::Receiver<WinCommand>,
    ) {
        let asks = config.needs_input && config.split == Split::Below;
        let focus = focus && !asks;
        self.screen
            .floats
            .open(buf, config, focus, event_tx, cmd_rx);
        if asks {
            self.ask_user(Demand::Window);
        }
    }

    pub(super) fn asks_cadence(&self) -> Cadence {
        let until = self.asks.attention.deadline();
        until.map_or(Cadence::IDLE, |until| {
            let left = until.0.saturating_sub(self.asks.now().0);
            Cadence::after(Duration::from_millis(left))
        })
    }
}
