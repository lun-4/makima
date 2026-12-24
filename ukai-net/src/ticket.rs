//! What lets a device in, a machine or a phone.

use std::fmt;

use iroh::EndpointId;

use crate::Address;

/// Then the node, a secret, and the [`Address::places`] of the node with commas between them. It is
/// short, to fit a QR code.
const TICKET_PREFIX: &str = "ukai1";
const NODE_CHARS: usize = 64;
/// 128 bits, for something that works once and for 10 minutes.
pub const TICKET_SECRET_CHARS: usize = 32;
const COMMA: char = ',';

#[derive(Debug, Eq, PartialEq)]
pub struct Ticket {
    pub address: Address,
    pub secret: String,
}

impl fmt::Display for Ticket {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { address, secret } = self;
        let node = address.0.id;
        let places = address.places().join(&COMMA.to_string());
        write!(formatter, "{TICKET_PREFIX}{node}{secret}{places}")
    }
}

impl Ticket {
    /// Finds it anywhere in a text, such as the address of the web client or a whole command.
    #[must_use]
    pub fn find(text: &str) -> Option<Self> {
        text.match_indices(TICKET_PREFIX)
            .find_map(|(at, prefix)| Self::parse(&text[at + prefix.len()..]))
    }

    fn parse(text: &str) -> Option<Self> {
        let text = text.split(char::is_whitespace).next()?;
        let (node, rest) = text.split_at_checked(NODE_CHARS)?;
        let (secret, places) = rest.split_at_checked(TICKET_SECRET_CHARS)?;
        let is_hex = |byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f');
        if !secret.bytes().all(is_hex) {
            return None;
        }
        let node: EndpointId = node.parse().ok()?;
        let places = places.split(COMMA).filter(|place| !place.is_empty());
        Some(Self {
            address: Address::at(*node.as_bytes(), places)?,
            secret: secret.to_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use iroh::SecretKey;
    use test_case::test_case;

    use super::*;

    const RELAY: &str = "https://relay.example/";

    fn ticket(places: &[&str]) -> Ticket {
        let node = SecretKey::from_bytes(&[7; 32]).public();
        Ticket {
            address: Address::at(*node.as_bytes(), places.iter().copied()).unwrap(),
            secret: "0f".repeat(TICKET_SECRET_CHARS / 2),
        }
    }

    #[test_case(&[RELAY, "192.168.1.2:4000", "2001:db8::1:4001"] ; "with a relay")]
    #[test_case(&["192.168.1.2:4000", "2001:db8::1:4001"] ; "without a relay")]
    #[test_case(&[] ; "nowhere")]
    fn a_ticket_is_found_again_wherever_it_was_pasted_from(places: &[&str]) {
        let ticket = ticket(places);
        let text = ticket.to_string();
        assert!(text.ends_with(&places.join(",")), "{text}");
        for pasted in [
            text.clone(),
            format!("  {text}\n"),
            format!("https://example.org/ukai1/#{text}"),
            format!("makima daemon enroll {text} # on the desk"),
        ] {
            assert_eq!(Ticket::find(&pasted).as_ref(), Some(&ticket), "{pasted}");
        }
    }

    #[test_case(|_| String::new() ; "nothing")]
    #[test_case(|text| text.replace("ukai1", "phone1") ; "another prefix")]
    #[test_case(|text| text[..60].to_owned() ; "cut off in the node")]
    #[test_case(|text| text[..80].to_owned() ; "cut off in the secret")]
    #[test_case(|text| text.replace("0f0f", "0F0F") ; "a secret in capitals")]
    #[test_case(|text| text + ",somewhere" ; "a place that is none")]
    #[test_case(|_| format!("ukai1{}", "7b".repeat(200)) ; "one of an older version")]
    #[test_case(|_| format!("ukai1{}", "é".repeat(100)) ; "letters of two bytes")]
    fn anything_else_is_no_ticket(spoiled: fn(String) -> String) {
        let text = spoiled(ticket(&[RELAY]).to_string());
        assert_eq!(Ticket::find(&text), None, "{text}");
    }

    #[test]
    fn a_ticket_names_a_handful_of_places_and_the_best_first() {
        let many = [
            "fe80::1:1",
            "2001:db8::1:1",
            "172.17.0.1:1",
            "172.18.0.1:1",
            "172.19.0.1:1",
            "192.168.1.2:1",
        ];
        let places = ticket(&many).address.places();
        assert_eq!(places.len(), 4);
        assert_eq!(places[0], "192.168.1.2:1");
        assert!(places.iter().all(|place| !place.starts_with("fe80")));
    }
}
