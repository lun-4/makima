//! What lets a device in, as text and as a QR code.

use std::fmt;

use qrcode::{Color, EcLevel, QrCode};
use ukai_directory::NodeId;
use ukai_net::Address;
use ukai_protocol::DARK_MODULE;

/// Then the node, a secret, and the [`Address::places`] of the node with commas between them. It is
/// short, to fit a QR code.
const TICKET_PREFIX: &str = "ukai1";
const NODE_CHARS: usize = 64;
/// 128 bits, for something that works once and for 10 minutes.
pub(crate) const TICKET_SECRET_CHARS: usize = 32;
const COMMA: char = ',';
const LIGHT_MODULE: &str = ".";

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Ticket {
    pub(crate) address: Address,
    pub(crate) secret: String,
}

impl fmt::Display for Ticket {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let node = NodeId::from_bytes(self.address.node());
        let places = self.address.places().join(&COMMA.to_string());
        write!(formatter, "{TICKET_PREFIX}{node}{}{places}", self.secret)
    }
}

impl Ticket {
    /// Finds it anywhere in a text, such as the address of the web client or a whole command.
    pub(crate) fn find(text: &str) -> Option<Self> {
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
        let node = NodeId::try_from(node.to_owned()).ok()?;
        let places = places.split(COMMA).filter(|place| !place.is_empty());
        Some(Self {
            address: Address::at(*node.as_bytes(), places)?,
            secret: secret.to_owned(),
        })
    }
}

/// As in [`ukai_protocol::Invitation::qr`].
pub(crate) fn qr(text: &str) -> Vec<String> {
    let Ok(code) = QrCode::with_error_correction_level(text, EcLevel::L) else {
        return Vec::new();
    };
    let row = |row: &[Color]| {
        let modules = row
            .iter()
            .map(|module| module.select(DARK_MODULE, LIGHT_MODULE));
        modules.collect()
    };
    code.to_colors().chunks(code.width()).map(row).collect()
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::SigningKey;
    use test_case::test_case;

    use super::*;

    const RELAY: &str = "https://relay.example/";

    fn ticket(places: &[&str]) -> Ticket {
        let node = NodeId::of(&SigningKey::from_bytes(&[7; 32]));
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

    #[test]
    fn a_text_that_fits_no_code_has_none() {
        assert!(qr(&"a".repeat(5000)).is_empty());
        let code = qr("ukai1");
        assert!(code.iter().all(|row| row.len() == code.len()));
        // The corner that a camera looks for.
        assert!(code[0].starts_with("#######."), "{}", code[0]);
    }
}
