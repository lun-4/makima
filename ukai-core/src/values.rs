use std::fmt;

use makima_json::{FromJson, RawRef, Read, Reader};
use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::Error as _};
use serde_json::value::RawValue;

pub(crate) const KEY_BYTES: usize = 32;

/// A connection to another node.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct LinkId(pub u32);

/// An ordered stream of bytes each way.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct StreamId(pub u32);

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct SaveId(pub u32);

/// Something that a part asked the daemon.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct AskId(u32);

impl AskId {
    pub(crate) fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// Something that the shell waits for. The shell makes it up, and uses none twice.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct QuestionId(pub u32);

/// The secret key of this device. Never shown, also not in a log.
#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct Key(pub [u8; KEY_BYTES]);

impl fmt::Debug for Key {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Key(..)")
    }
}

/// JSON that the core passes on as it is. Its shape is that of the protocol it comes from.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Raw(Box<str>);

impl Raw {
    #[must_use]
    pub fn text(&self) -> &str {
        &self.0
    }
}

impl Default for Raw {
    fn default() -> Self {
        Self(RawValue::NULL.get().into())
    }
}

impl From<RawRef<'_>> for Raw {
    fn from(raw: RawRef<'_>) -> Self {
        Self(raw.text().into())
    }
}

impl<'json> FromJson<'json> for Raw {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        RawRef::read(reader).map(Self::from)
    }
}

impl<'de> Deserialize<'de> for Raw {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Box::<RawValue>::deserialize(deserializer).map(|raw| Self(raw.into()))
    }
}

impl Serialize for Raw {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let raw: &RawValue = serde_json::from_str(&self.0).map_err(S::Error::custom)?;
        raw.serialize(serializer)
    }
}

#[cfg(test)]
mod tests {
    use makima_json::from_str;

    use super::*;

    #[test]
    fn raw_json_goes_from_the_wire_to_the_shell_as_it_is() {
        const TEXT: &str = r#"{"b": [1.50, "\u00e9"], "a":null}"#;
        let raw: Raw = from_str(TEXT).unwrap();
        assert_eq!(serde_json::to_string(&raw).unwrap(), TEXT);
        assert_eq!(serde_json::from_str::<Raw>(TEXT).unwrap(), raw);
    }
}
