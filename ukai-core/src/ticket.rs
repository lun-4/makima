//! The code that lets a device in. `ukai-net/src/ticket.rs` writes it.

use std::fmt;

const PREFIX: &str = "ukai1";
/// Older machines made tickets of their own for phones.
const OLD_PREFIX: &str = "phone1";
const NODE_CHARS: usize = 64;
const SECRET_CHARS: usize = 32;
const COMMA: char = ',';
const URL: &str = "://";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Ticket {
    /// The machine that made it.
    pub node: String,
    pub secret: String,
    /// Without one, the machine can be reached only on the network it was on.
    pub relay: Option<String>,
    /// Where the machine is without a relay: an ip, a colon and a port each.
    pub direct: Vec<String>,
}

/// Why a text lets nobody in, for the user.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TicketError {
    NoTicket,
    Outdated,
    /// It does not say where the machine is.
    Nowhere,
    /// It names no relay, and this device needs one.
    NoRelay,
}

impl fmt::Display for TicketError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::NoTicket => "This is not a code for a new device, or only a part of one.",
            Self::Outdated => {
                "This code comes from an older version of makima. Update makima on that machine, \
                 and make a new code there."
            }
            Self::Nowhere => {
                "This code does not say where the machine is. Check that the machine is online, \
                 and make a new code there."
            }
            Self::NoRelay => {
                "This code names no relay, and a browser can reach your machine through nothing \
                 else. Start `makima ukai daemon` there without `--relay off`, check that it is online, \
                 and make a new code."
            }
        })
    }
}

impl std::error::Error for TicketError {}

impl Ticket {
    /// Finds it anywhere in a text, such as an address or a whole command.
    pub fn find(text: &str, needs_relay: bool) -> Result<Self, TicketError> {
        let mut places = text.match_indices(PREFIX);
        let ticket = places.find_map(|(at, prefix)| Self::parse(&text[at + prefix.len()..]));
        let Some(ticket) = ticket else {
            return Err(if text.contains(OLD_PREFIX) {
                TicketError::Outdated
            } else {
                TicketError::NoTicket
            });
        };
        match &ticket.relay {
            None if needs_relay => Err(TicketError::NoRelay),
            None if ticket.direct.is_empty() => Err(TicketError::Nowhere),
            _ => Ok(ticket),
        }
    }

    fn parse(text: &str) -> Option<Self> {
        let text = text.split(char::is_whitespace).next()?;
        let (node, rest) = text.split_at_checked(NODE_CHARS)?;
        let (secret, places) = rest.split_at_checked(SECRET_CHARS)?;
        let is_hex = |byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f');
        if !node.bytes().chain(secret.bytes()).all(is_hex) {
            return None;
        }
        let places = places.split(COMMA).filter(|place| !place.is_empty());
        let (relays, direct): (Vec<&str>, Vec<&str>) =
            places.partition(|place| place.contains(URL));
        Some(Self {
            node: node.to_owned(),
            secret: secret.to_owned(),
            relay: relays.first().map(ToString::to_string),
            direct: direct.into_iter().map(str::to_owned).collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const RELAY: &str = "https://relay.example/";
    const DIRECT: &str = "192.168.1.2:4000";

    fn code(places: &str) -> String {
        let (node, secret) = ("ea".repeat(NODE_CHARS / 2), "0f".repeat(SECRET_CHARS / 2));
        format!("{PREFIX}{node}{secret}{places}")
    }

    #[test_case(&[RELAY, DIRECT] ; "with_everything")]
    #[test_case(&[DIRECT] ; "without_a_relay")]
    fn a_ticket_is_found_in_a_command(places: &[&str]) {
        let text = format!("makima ukai enroll {}\n", code(&places.join(",")));
        let ticket = Ticket::find(&text, false).unwrap();
        let found: Vec<&str> = ticket
            .relay
            .iter()
            .chain(&ticket.direct)
            .map(|it| &**it)
            .collect();
        assert_eq!(found, places);
    }

    #[test_case("", false, TicketError::NoTicket ; "nothing")]
    #[test_case(&code(RELAY)[..80], false, TicketError::NoTicket ; "a_part_of_one")]
    #[test_case(&code(""), false, TicketError::Nowhere ; "one_without_a_place")]
    #[test_case(&code(DIRECT), true, TicketError::NoRelay ; "one_without_a_relay_for_a_browser")]
    #[test_case(&code(RELAY).replace(PREFIX, OLD_PREFIX), false, TicketError::Outdated ; "an_old_one")]
    fn it_says_what_is_wrong(text: &str, needs_relay: bool, expected: TicketError) {
        assert_eq!(Ticket::find(text, needs_relay), Err(expected));
    }
}
