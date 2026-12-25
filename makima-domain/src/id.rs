use std::fmt;
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;
use uuid::{Builder, Uuid};

const UUID_BYTES: usize = 16;
/// What [`MakimaId::from_parts`] needs besides the time.
pub const RANDOM_BYTES: usize = 10;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MakimaIdParseError {
    #[error("empty id")]
    Empty,
    #[error("invalid base58 character {0:?} at {1}")]
    InvalidBase58(char, usize),
    #[error("base58 string has a length that cannot decode to whole bytes")]
    InvalidBase58Length,
    #[error("id decoded to {0} bytes, expected {UUID_BYTES}")]
    InvalidByteLen(usize),
}

/// The canonical unique id for anything in makima (sessions, and message
/// nodes once history is a tree): time-ordered, base58-encoded, backed by a
/// UUIDv7.
///
/// Serializes and parses as base58 only.
///
/// Note: base58 encoding is variable-length (21-22 chars for 16 bytes).
/// v7 ids encode to a stable 21 chars, so lexical sort orders them
/// chronologically. Nothing in makima sorts by the string form today;
/// storage uses the embedded timestamp directly. See issue #264 for future
/// tree-ordered history work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MakimaId([u8; UUID_BYTES]);

impl MakimaId {
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    #[allow(clippy::disallowed_methods)]
    pub fn generate() -> Self {
        Self(Uuid::now_v7().into_bytes())
    }

    /// # Panics
    ///
    /// Always: there are no random bytes and no clock in there.
    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    pub fn generate() -> Self {
        panic!("ids are not made in wasm")
    }

    /// For whoever has no clock and no random bytes of its own.
    pub fn from_parts(created_ms: u64, random: &[u8; RANDOM_BYTES]) -> Self {
        let uuid = Builder::from_unix_timestamp_millis(created_ms, random).into_uuid();
        Self(uuid.into_bytes())
    }

    pub fn as_bytes(&self) -> &[u8; UUID_BYTES] {
        &self.0
    }

    /// The wall-clock time embedded at generation, with millisecond
    /// precision. `None` for ids that are not UUIDv7.
    pub fn created_at(&self) -> Option<SystemTime> {
        let (secs, nanos) = Uuid::from_bytes(self.0).get_timestamp()?.to_unix();
        Some(UNIX_EPOCH + Duration::new(secs, nanos))
    }
}

macro_rules! lifecycle_id {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(
            Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(MakimaId);

        impl $name {
            pub fn generate() -> Self {
                Self(MakimaId::generate())
            }

            pub fn created_at(&self) -> Option<SystemTime> {
                self.0.created_at()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl FromStr for $name {
            type Err = MakimaIdParseError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                value.parse().map(Self)
            }
        }
    };
}

lifecycle_id!(AgentId, "Durable identity of one logical agent.");
/// Stable identity of one accepted agent turn.
///
/// Agent and turn identities are nominal and cannot be interchanged:
///
/// ```compile_fail
/// use makima_domain::id::{AgentId, TurnId};
///
/// fn accepts_turn(_: TurnId) {}
/// accepts_turn(AgentId::generate());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TurnId(MakimaId);

impl TurnId {
    pub fn generate() -> Self {
        Self(MakimaId::generate())
    }

    /// The turn that a message starts which had joined another turn. The id of
    /// the message orders it among the other turns by when it was sent.
    pub fn of_message(message: MakimaId) -> Self {
        Self(message)
    }

    /// When the turn was admitted.
    pub fn created_at(&self) -> Option<SystemTime> {
        self.0.created_at()
    }

    /// The underlying id, which orders by creation time against other ids.
    pub fn makima_id(&self) -> MakimaId {
        self.0
    }
}

impl fmt::Display for TurnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for TurnId {
    type Err = MakimaIdParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

impl fmt::Display for MakimaId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&bs58::encode(&self.0).into_string())
    }
}

impl FromStr for MakimaId {
    type Err = MakimaIdParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.is_empty() {
            return Err(MakimaIdParseError::Empty);
        }
        decode_base58(s)
    }
}

fn decode_base58(s: &str) -> Result<MakimaId, MakimaIdParseError> {
    let bytes = bs58::decode(s).into_vec().map_err(|e| match e {
        bs58::decode::Error::InvalidCharacter { character, index } => {
            MakimaIdParseError::InvalidBase58(character, index)
        }
        bs58::decode::Error::NonAsciiCharacter { index } => {
            MakimaIdParseError::InvalidBase58('\u{FFFD}', index)
        }
        _ => MakimaIdParseError::InvalidBase58Length,
    })?;
    if bytes.len() != UUID_BYTES {
        return Err(MakimaIdParseError::InvalidByteLen(bytes.len()));
    }
    let mut arr = [0u8; UUID_BYTES];
    arr.copy_from_slice(&bytes);
    Ok(MakimaId(arr))
}

impl Serialize for MakimaId {
    fn serialize<S: Serializer>(&self, ser: S) -> Result<S::Ok, S::Error> {
        ser.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for MakimaId {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let s = String::deserialize(de)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

/// A reference to a session as provided at an application boundary (ACP,
/// session resume, SDK mode).
///
/// Base58 has one spelling per id, so the cached string is always the
/// canonical form and [`as_str`](Self::as_str) borrows instead of formatting.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SessionRef {
    id: MakimaId,
    raw: String,
}

impl SessionRef {
    pub fn from_id(id: MakimaId) -> Self {
        Self {
            id,
            raw: id.to_string(),
        }
    }

    pub fn generate() -> Self {
        Self::from_id(MakimaId::generate())
    }

    pub fn as_str(&self) -> &str {
        &self.raw
    }

    pub fn id(&self) -> MakimaId {
        self.id
    }
}

impl From<MakimaId> for SessionRef {
    fn from(id: MakimaId) -> Self {
        Self::from_id(id)
    }
}

impl fmt::Display for SessionRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

impl FromStr for SessionRef {
    type Err = MakimaIdParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse().map(Self::from_id)
    }
}

impl<'de> Deserialize<'de> for SessionRef {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let s = String::deserialize(de)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

impl Serialize for SessionRef {
    fn serialize<S: Serializer>(&self, ser: S) -> Result<S::Ok, S::Error> {
        ser.serialize_str(&self.raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    const SAMPLE_HEX: &str = "01965087-4c71-7f00-8000-000000000000";
    const SAMPLE_BASE58: &str = "CNK1hV6GWoysH3KQMm5wu";
    const SAMPLE_MILLIS: u64 = 0x0196_5087_4c71;
    const V4_HEX: &str = "01965087-4c71-4f00-8000-000000000000";

    #[test_case(SAMPLE_HEX => Some(Duration::from_millis(SAMPLE_MILLIS)) ; "v7")]
    #[test_case(V4_HEX => None ; "v4")]
    fn created_at_reads_the_v7_timestamp(hex: &str) -> Option<Duration> {
        let id = MakimaId(Uuid::parse_str(hex).unwrap().into_bytes());
        id.created_at()
            .map(|time| time.duration_since(UNIX_EPOCH).unwrap())
    }

    #[test]
    fn an_id_from_parts_is_a_v7_one() {
        let mut random = [0; RANDOM_BYTES];
        random[0] = 0x0f;
        let id = MakimaId::from_parts(SAMPLE_MILLIS, &random);
        assert_eq!(id.to_string(), SAMPLE_BASE58);
    }

    #[test]
    fn roundtrip_base58() {
        let id = MakimaId::generate();
        let s = id.to_string();
        assert!((21..=22).contains(&s.len()));
        assert_eq!(s.parse::<MakimaId>().unwrap(), id);
        assert!(id.created_at().is_some());
    }

    #[test_case("00000000-0000-7000-8000-000000000000")]
    #[test_case("00000001-0002-7000-8000-000000000000")]
    fn roundtrips_leading_zero_bytes(hex: &str) {
        let id = MakimaId(Uuid::parse_str(hex).unwrap().into_bytes());
        assert_eq!(id.to_string().parse::<MakimaId>().unwrap(), id);
    }

    #[test]
    fn parses_base58() {
        let expected = MakimaId(Uuid::parse_str(SAMPLE_HEX).unwrap().into_bytes());
        assert_eq!(SAMPLE_BASE58.parse::<MakimaId>(), Ok(expected));
    }

    #[test_case("" => matches Err(MakimaIdParseError::Empty))]
    #[test_case(SAMPLE_HEX => matches Err(MakimaIdParseError::InvalidBase58('0', 0)))]
    #[test_case("O" => matches Err(MakimaIdParseError::InvalidBase58('O', 0)))]
    #[test_case("2j87v4grC" => matches Err(MakimaIdParseError::InvalidByteLen(_)))]
    fn rejects_bad(s: &str) -> Result<MakimaId, MakimaIdParseError> {
        s.parse()
    }

    #[test]
    fn serde_keyed_base58() {
        let id = MakimaId::generate();
        let s = serde_json::to_string(&id).unwrap();
        assert!((23..=24).contains(&s.len()));
        let back: MakimaId = serde_json::from_str(&s).unwrap();
        assert_eq!(back, id);
    }

    #[test_case(true; "agent")]
    #[test_case(false; "turn")]
    fn lifecycle_ids_preserve_storage_encoding(agent: bool) {
        fn check<T>(id: T)
        where
            T: Copy
                + fmt::Debug
                + fmt::Display
                + FromStr<Err = MakimaIdParseError>
                + PartialEq
                + Serialize,
            for<'de> T: Deserialize<'de>,
        {
            let encoded = serde_json::to_string(&id).unwrap();
            assert_eq!(encoded, format!("\"{id}\""));
            assert_eq!(serde_json::from_str::<T>(&encoded).unwrap(), id);
            assert_eq!(id.to_string().parse::<T>().unwrap(), id);
        }

        if agent {
            check(AgentId::generate());
        } else {
            check(TurnId::generate());
        }
    }

    #[test]
    fn ref_from_id_is_canonical_base58() {
        let id = MakimaId::generate();
        let session_ref = SessionRef::from(id);
        assert_eq!(session_ref.as_str(), id.to_string());
        assert_eq!(session_ref.id(), id);
    }
}
