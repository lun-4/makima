use crate::{
    api::{Ticket, TicketError},
    phone::id_of,
};

/// Older machines made tickets of their own for phones.
const OLD_PREFIX: &str = "phone1";

/// Finds it anywhere in a text, such as the address of the web client or a whole command.
#[uniffi::export]
pub fn parse_ticket(text: String) -> Result<Ticket, TicketError> {
    let Some(ukai_net::Ticket { address, secret }) = ukai_net::Ticket::find(&text) else {
        return Err(if text.contains(OLD_PREFIX) {
            TicketError::Outdated
        } else {
            TicketError::NoTicket
        });
    };
    let (relay, direct) = (address.relay(), address.direct());
    if relay.is_none() && direct.is_empty() {
        return Err(TicketError::Nowhere);
    }
    Ok(Ticket {
        node: id_of(address.node()),
        secret,
        relay,
        direct,
    })
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    /// A key that is on the curve, as iroh wants it.
    const NODE: &str = "ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c";
    const SECRET: &str = "0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f";
    const RELAY: &str = "https://relay.example/";
    const DIRECT: [&str; 2] = ["192.168.1.2:4000", "2001:db8::1:4001"];

    fn code(places: &str) -> String {
        format!("ukai1{NODE}{SECRET}{places}")
    }

    #[test_case(Some(RELAY), &DIRECT ; "with_everything")]
    #[test_case(Some(RELAY), &[] ; "with_a_relay_only")]
    #[test_case(None, &DIRECT ; "without_a_relay")]
    fn a_ticket_keeps_every_place(relay: Option<&str>, direct: &[&str]) {
        let places: Vec<&str> = relay.iter().chain(direct).copied().collect();
        let text = format!("makima daemon enroll {}\n", code(&places.join(",")));
        let expected = Ticket {
            node: NODE.to_owned(),
            secret: SECRET.to_owned(),
            relay: relay.map(str::to_owned),
            direct: direct.iter().map(ToString::to_string).collect(),
        };
        assert_eq!(parse_ticket(text), Ok(expected));
    }

    #[test_case(String::new(), TicketError::NoTicket ; "nothing")]
    #[test_case(code(RELAY)[..80].to_owned(), TicketError::NoTicket ; "a_part_of_one")]
    #[test_case(code(""), TicketError::Nowhere ; "one_without_a_place")]
    #[test_case(code(RELAY).replace("ukai1", "https://example.org/#phone1"), TicketError::Outdated ; "one_of_an_older_machine")]
    fn it_says_what_is_wrong_with_anything_else(text: String, expected: TicketError) {
        assert_eq!(parse_ticket(text), Err(expected));
    }
}
