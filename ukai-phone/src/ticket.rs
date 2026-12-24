//! What a machine shows for a phone to scan.

use crate::api::Ticket;

const PREFIX: &str = "phone1";
const NODE_CHARS: usize = 64;
const SECRET_CHARS: usize = 32;
const RELAY_SCHEMES: [&str; 2] = ["https://", "http://"];

/// Also from the address of the web client that has the ticket in it.
#[uniffi::export]
#[must_use]
pub fn parse_ticket(text: String) -> Option<Ticket> {
    let (_, rest) = text.split_once(PREFIX)?;
    let (node, rest) = rest.trim().split_at_checked(NODE_CHARS)?;
    let (secret, relay) = rest.split_at_checked(SECRET_CHARS)?;
    let is_hex = |text: &str| {
        text.bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    };
    let host = RELAY_SCHEMES
        .iter()
        .find_map(|scheme| relay.strip_prefix(scheme))?;
    let is_relay = !host.is_empty() && !host.contains(char::is_whitespace);
    (is_hex(node) && is_hex(secret) && is_relay).then(|| Ticket {
        node: node.to_owned(),
        secret: secret.to_owned(),
        relay: relay.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const RELAY: &str = "https://relay.example./";

    fn ticket() -> String {
        let (node, secret) = ("ab".repeat(32), "0f".repeat(16));
        format!("{PREFIX}{node}{secret}{RELAY}")
    }

    #[test_case("", "" ; "alone")]
    #[test_case("https://example.org/ukai/#", "" ; "in_an_address")]
    #[test_case("  ", "\n" ; "with_blanks_around_it")]
    fn a_ticket_is_read(before: &str, after: &str) {
        let read = parse_ticket(format!("{before}{}{after}", ticket())).unwrap();
        assert_eq!(read.node, "ab".repeat(32));
        assert_eq!(read.secret, "0f".repeat(16));
        assert_eq!(read.relay, RELAY);
    }

    #[test_case(String::new() ; "nothing")]
    #[test_case(ticket().replace("ab", "zz") ; "no_hex")]
    #[test_case(ticket().replace(RELAY, "") ; "no_relay")]
    #[test_case(ticket().replace("https", "ftp") ; "no_web_address")]
    #[test_case(format!("{PREFIX}{}", "é".repeat(64)) ; "cut_inside_a_letter")]
    fn anything_else_is_no_ticket(text: String) {
        assert_eq!(parse_ticket(text), None);
    }
}
