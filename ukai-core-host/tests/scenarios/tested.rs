use ukai_core::{Effect, Input, Start, Time, replay::Play};
use ukai_core_host::Host;

/// `ukai-core.wasm`, as the phone and the TUI run it.
struct Tested(Host);

impl Play for Tested {
    fn begin(start: &Start) -> Self {
        Self(Host::new(start).unwrap())
    }

    fn handle(&mut self, now: Time, input: Input) -> Vec<Effect> {
        self.0.handle(now, &input).unwrap()
    }

    fn ticket_problem(&mut self, text: &str, needs_relay: bool) -> Option<String> {
        self.0.ticket_problem(text, needs_relay).unwrap()
    }
}
