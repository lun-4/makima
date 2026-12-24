use ukai_protocol::NodeInfo;

use crate::{effect::Via, input::Start, stored::Stored};

pub(crate) const NOT_CONNECTED: &str = "not connected";
const LOGIN: &str = "login=";

/// What more than one part needs. Everybody reads it, and one part writes it.
pub(crate) struct Known {
    /// Of the screen, until the user says another one.
    default_name: String,
    pub(crate) is_served: bool,
    /// Where new streams to the daemon go, or why there is no way. Written by the network part. All
    /// parts [hear](crate::part::Part::moved) when it changes.
    pub(crate) way: Result<Via, String>,
    /// Written by any part. [`Core`](crate::Core) saves it once the input is handled.
    pub(crate) stored: Stored,
    /// Lets a browser in once. Written by the daemon part.
    pub(crate) code: Option<String>,
    /// This device, once it is on the network. Written by the network part.
    pub(crate) node: Option<String>,
    /// Written by the daemon part, as the next one.
    pub(crate) nodes: Vec<NodeInfo>,
    /// The machine that answers.
    pub(crate) answering: Option<String>,
}

impl Known {
    pub(crate) fn new(start: &Start, stored: Stored) -> Self {
        Self {
            default_name: start.screen.name.clone(),
            is_served: start.is_served,
            way: if start.is_served {
                Ok(Via::Daemon)
            } else {
                Err(NOT_CONNECTED.to_owned())
            },
            stored,
            code: login_code(&start.text),
            node: None,
            nodes: Vec::new(),
            answering: None,
        }
    }

    pub(crate) fn name(&self) -> &str {
        let name = self.stored.name.as_deref();
        name.unwrap_or(&self.default_name)
    }

    /// What lets this client in. A node needs none.
    pub(crate) fn token(&self) -> &str {
        let token = self.code.as_ref().or(self.stored.token.as_ref());
        token.map_or("", String::as_str)
    }

    pub(crate) fn machine_name(&self, id: &str) -> Option<&str> {
        let node = self.nodes.iter().find(|node| node.id == id);
        node.map(|node| node.name.as_str())
    }
}

fn login_code(text: &str) -> Option<String> {
    let code = text.strip_prefix(LOGIN)?;
    let is_code = !code.is_empty() && code.bytes().all(|byte| byte.is_ascii_hexdigit());
    is_code.then(|| code.to_owned())
}
