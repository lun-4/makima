//! Who gets the keys, the wheel and what is pasted, in a tab of makima and in a thread of ukai-tui alike:
//! asks-10 and asks-11 of `.agents/makima-plans/120-ukai-core-behaviour.md`. What the user opened goes
//! before what came up by itself, and that takes nothing before the user can mean it.

/// Goes with the field while the user writes there and something waits.
pub const PAUSE_TO_ANSWER: &str = " The agent waits for you. Pause, and you can answer.";

/// The first of these that is there. What comes first is drawn above the rest, but not always a permission,
/// which has the place of the field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Front<L> {
    Menu,
    Above(L),
    Permission,
    /// Also one that a plugin asks in a window of its own.
    Question,
    Window,
    Plan,
    Field,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Permission,
    Question,
}

/// What a holder has on screen. `above` is the uppermost list, search, dialog or help.
#[derive(Clone, Copy, Debug)]
pub struct OnTop<L> {
    pub menu: bool,
    pub above: Option<L>,
    /// Unless the user put it off.
    pub ask: Option<Kind>,
    /// A window that stands free has the focus.
    pub popup: bool,
    /// Any window has it.
    pub window: bool,
    pub plan: bool,
    pub takes_answers: bool,
}

impl<L: Copy> OnTop<L> {
    pub fn front(&self) -> Front<L> {
        let ask = self.ask.filter(|_| self.takes_answers);
        match (self.above, ask) {
            _ if self.menu => Front::Menu,
            (Some(above), _) => Front::Above(above),
            (None, Some(Kind::Permission)) => Front::Permission,
            (None, Some(Kind::Question)) if !self.popup => Front::Question,
            _ if self.window => Front::Window,
            _ if self.plan && self.takes_answers => Front::Plan,
            _ => Front::Field,
        }
    }

    /// Whether what came up by itself is under something else. Once that is gone, it comes up anew.
    pub fn is_covered(&self) -> bool {
        let is_below_window = match self.ask {
            Some(Kind::Permission) => false,
            Some(Kind::Question) => self.popup,
            None => self.window,
        };
        self.menu || self.above.is_some() || is_below_window
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const NOTHING: OnTop<()> = OnTop {
        menu: false,
        above: None,
        ask: None,
        popup: false,
        window: false,
        plan: false,
        takes_answers: true,
    };
    const ALL: OnTop<()> = OnTop {
        menu: true,
        above: Some(()),
        ask: Some(Kind::Permission),
        popup: true,
        window: true,
        plan: true,
        takes_answers: true,
    };

    #[test_case(ALL, Front::Menu ; "a_menu")]
    #[test_case(OnTop { menu: false, ..ALL }, Front::Above(()) ; "a_list")]
    #[test_case(OnTop { menu: false, above: None, ..ALL }, Front::Permission ; "a_permission")]
    #[test_case(OnTop { menu: false, above: None, ask: Some(Kind::Question), ..ALL }, Front::Window ; "a_window_that_stands_free")]
    #[test_case(OnTop { ask: Some(Kind::Question), window: true, plan: true, ..NOTHING }, Front::Question ; "a_question")]
    #[test_case(OnTop { window: true, plan: true, ..NOTHING }, Front::Window ; "a_window")]
    #[test_case(OnTop { plan: true, ..NOTHING }, Front::Plan ; "a_plan")]
    #[test_case(OnTop { plan: true, ask: Some(Kind::Permission), takes_answers: false, ..NOTHING }, Front::Field ; "the_field_while_nothing_takes_answers")]
    #[test_case(NOTHING, Front::Field ; "the_field")]
    fn the_first_has_the_keys(on_top: OnTop<()>, expected: Front<()>) {
        assert_eq!(on_top.front(), expected);
    }

    #[test_case(NOTHING, false ; "nothing")]
    #[test_case(OnTop { above: Some(()), ..NOTHING }, true ; "a_list")]
    #[test_case(OnTop { ask: Some(Kind::Permission), popup: true, window: true, ..NOTHING }, false ; "a_window_over_a_permission")]
    #[test_case(OnTop { ask: Some(Kind::Question), popup: true, window: true, ..NOTHING }, true ; "a_window_that_stands_free_over_a_question")]
    #[test_case(OnTop { ask: Some(Kind::Question), window: true, ..NOTHING }, false ; "a_split_beside_a_question")]
    #[test_case(OnTop { plan: true, window: true, ..NOTHING }, true ; "a_split_beside_a_plan")]
    fn what_goes_before_an_ask_covers_it(on_top: OnTop<()>, expected: bool) {
        assert_eq!(on_top.is_covered(), expected);
    }
}
