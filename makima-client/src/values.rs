use makima_json::{FromJson, RawRef, Read, Reader};
use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::Error as _};
use serde_json::value::RawValue;

/// Something that the shell waits for. The shell makes it up, and uses none twice.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct QuestionId(pub u32);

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
