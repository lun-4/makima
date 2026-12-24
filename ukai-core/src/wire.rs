//! What the core reads and writes of the protocols, in small types of its own. The enums of
//! `makima-protocol` and `ukai-protocol` have a reader for everything that any client may meet, and
//! those readers would be most of the wasm. So only names, texts and plain structs come from there.
//! Whatever is here has a test that the protocol's type is read or written the same.

use serde::Deserialize;

pub(crate) const LIST_NODES: &str = "_ukai/nodes/list";
pub(crate) const DIRECTORY_CHANGED: &str = "directory_changed";

/// Of `ukai_protocol::Event`.
#[derive(Deserialize)]
pub(crate) struct News {
    #[serde(rename = "type")]
    pub(crate) kind: String,
}

/// Of `makima_protocol::rpc::RpcError`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub(crate) struct Failure {
    pub(crate) code: i64,
    pub(crate) message: String,
}

#[cfg(test)]
mod tests {
    use makima_protocol::rpc::RpcError;
    use serde_json::{from_value, json, to_value};
    use ukai_protocol::{Event, REFUSED_CODE, Request};

    use super::*;

    const MESSAGE: &str = "a reason";

    #[test]
    fn methods_are_those_of_the_protocol() {
        let request = json!({ "method": LIST_NODES, "params": {} });
        assert_eq!(to_value(Request::ListNodes {}).unwrap(), request);
    }

    #[test]
    fn what_the_protocol_writes_is_read() {
        let news: News = from_value(to_value(Event::DirectoryChanged).unwrap()).unwrap();
        assert_eq!(news.kind, DIRECTORY_CHANGED);
        let error = to_value(RpcError::new(REFUSED_CODE, MESSAGE)).unwrap();
        let expected = Failure {
            code: REFUSED_CODE,
            message: MESSAGE.to_owned(),
        };
        assert_eq!(from_value::<Failure>(error).unwrap(), expected);
    }
}
