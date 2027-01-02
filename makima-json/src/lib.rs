//! Reads the JSON that comes over the wire. The derives of serde make a reader for each type and
//! each source of JSON, which was too much wasm, and too slow for a long journal. Here one function
//! that is not generic walks over all objects, and a type adds only what it does with each key.
//! What goes between core and shell stays with serde, and so does what the core writes.
//!
//! [`record!`] and [`tagged!`] declare types that can be read. Unknown fields are skipped, since the
//! other end may be newer. A field that is missing is an error, unless it is an [`Option`] or marked
//! with `= default`. Text that is no JSON is an error too, also in what is skipped, and never a
//! panic.

use std::{borrow::Cow, collections::BTreeMap, ops::Range, str};

use thiserror::Error;

/// So that no input can end the stack. The protocol crates read half of it, so whatever they read
/// still fits with a few messages around it.
const MOST_DEPTH: usize = 256;
const WORD_BYTES: usize = 8;
const ONES: u64 = u64::from_le_bytes([1; WORD_BYTES]);
const TOP_BITS: u64 = u64::from_le_bytes([1 << 7; WORD_BYTES]);
const FIRST_PLAIN: u8 = b' ';
const HEX: u32 = 16;
const HEX_DIGITS: usize = 4;
const HIGH_SURROGATES: Range<u16> = 0xd800..0xdc00;

/// `at` is how many bytes were read before.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum Unreadable {
    #[error("unreadable JSON at byte {at}")]
    Unexpected { at: usize },
    #[error("the field `{field}` is missing in what ends at byte {at}")]
    Missing { field: &'static str, at: usize },
}

pub type Read<T> = Result<T, Unreadable>;

pub trait FromJson<'json>: Sized {
    fn read(reader: &mut Reader<'json>) -> Read<Self>;

    /// What a field of this type is when it is missing, if it may be.
    #[must_use]
    fn missing() -> Option<Self> {
        None
    }
}

/// Reads all of `text` as one value.
pub fn from_str<'json, T: FromJson<'json>>(text: &'json str) -> Read<T> {
    let mut reader = Reader {
        text,
        at: 0,
        depth: 0,
    };
    let value = T::read(&mut reader)?;
    match reader.peek() {
        None => Ok(value),
        Some(_) => Err(reader.unreadable()),
    }
}

pub fn from_slice<'json, T: FromJson<'json>>(bytes: &'json [u8]) -> Read<T> {
    let text = str::from_utf8(bytes).map_err(|error| Unreadable::Unexpected {
        at: error.valid_up_to(),
    })?;
    from_str(text)
}

/// Where reading is in a text. Between two calls that is never within a letter.
pub struct Reader<'json> {
    text: &'json str,
    at: usize,
    depth: usize,
}

impl<'json> Reader<'json> {
    fn unreadable(&self) -> Unreadable {
        Unreadable::Unexpected { at: self.at }
    }

    fn rest(&self) -> &'json [u8] {
        &self.text.as_bytes()[self.at..]
    }

    /// The first byte of what comes next, after any blanks.
    fn peek(&mut self) -> Option<u8> {
        let is_blank = |byte: &u8| matches!(byte, b' ' | b'\n' | b'\t' | b'\r');
        while self.rest().first().is_some_and(is_blank) {
            self.at += 1;
        }
        self.rest().first().copied()
    }

    fn takes(&mut self, byte: u8) -> bool {
        let is_next = self.peek() == Some(byte);
        self.at += usize::from(is_next);
        is_next
    }

    fn expect(&mut self, byte: u8) -> Read<()> {
        if self.takes(byte) {
            Ok(())
        } else {
            Err(self.unreadable())
        }
    }

    fn word(&mut self, word: &str) -> Read<()> {
        if !self.rest().starts_with(word.as_bytes()) {
            return Err(self.unreadable());
        }
        self.at += word.len();
        Ok(())
    }

    fn null(&mut self) -> Read<bool> {
        let is_null = self.peek() == Some(b'n');
        if is_null {
            self.word("null")?;
        }
        Ok(is_null)
    }

    fn bool(&mut self) -> Read<bool> {
        let is_true = self.peek() == Some(b't');
        self.word(if is_true { "true" } else { "false" })?;
        Ok(is_true)
    }

    fn digits(&mut self) -> Read<()> {
        let digits = self.rest().iter().take_while(|it| it.is_ascii_digit());
        let count = digits.count();
        self.at += count;
        if count == 0 {
            Err(self.unreadable())
        } else {
            Ok(())
        }
    }

    fn number(&mut self) -> Read<&'json str> {
        self.peek();
        let from = self.at;
        if self.rest().starts_with(b"-") {
            self.at += 1;
        }
        if self.rest().starts_with(b"0") {
            self.at += 1;
        } else {
            self.digits()?;
        }
        if self.rest().starts_with(b".") {
            self.at += 1;
            self.digits()?;
        }
        if let [b'e' | b'E', rest @ ..] = self.rest() {
            self.at += 1 + usize::from(matches!(rest, [b'+' | b'-', ..]));
            self.digits()?;
        }
        Ok(&self.text[from..self.at])
    }

    /// Goes to the next quote or backslash of a string, eight bytes at a time.
    fn plain(&mut self) -> Read<u8> {
        while let Some(chunk) = self.rest().first_chunk::<WORD_BYTES>() {
            let word = u64::from_le_bytes(*chunk);
            let zeros = |word: u64| word.wrapping_sub(ONES) & !word;
            let quotes = zeros(word ^ (ONES * u64::from(b'"')));
            let slashes = zeros(word ^ (ONES * u64::from(b'\\')));
            let controls = word.wrapping_sub(ONES * u64::from(FIRST_PLAIN)) & !word;
            // Bits above the lowest one may be wrong, and that one never is.
            let found = (quotes | slashes | controls) & TOP_BITS;
            if found != 0 {
                self.at += found.trailing_zeros() as usize / WORD_BYTES;
                break;
            }
            self.at += WORD_BYTES;
        }
        let is_plain = |byte: &&u8| !matches!(byte, b'"' | b'\\' | ..FIRST_PLAIN);
        self.at += self.rest().iter().take_while(is_plain).count();
        match self.rest().first() {
            Some(byte @ (b'"' | b'\\')) => Ok(*byte),
            _ => Err(self.unreadable()),
        }
    }

    fn string(&mut self) -> Read<Cow<'json, str>> {
        self.expect(b'"')?;
        let mut text = String::new();
        loop {
            let from = self.at;
            let end = self.plain()?;
            let plain = &self.text[from..self.at];
            self.at += 1;
            if end == b'"' && text.is_empty() {
                return Ok(Cow::Borrowed(plain));
            }
            text.push_str(plain);
            if end == b'"' {
                return Ok(Cow::Owned(text));
            }
            text.push(self.escaped()?);
        }
    }

    fn skip_string(&mut self) -> Read<()> {
        self.expect(b'"')?;
        while self.plain()? == b'\\' {
            self.at += 1;
            self.escaped()?;
        }
        self.at += 1;
        Ok(())
    }

    /// What stands behind a backslash.
    fn escaped(&mut self) -> Read<char> {
        let letter = match self.rest().first() {
            Some(byte @ (b'"' | b'\\' | b'/')) => char::from(*byte),
            Some(b'b') => '\u{8}',
            Some(b'f') => '\u{c}',
            Some(b'n') => '\n',
            Some(b'r') => '\r',
            Some(b't') => '\t',
            Some(b'u') => return self.unicode(),
            _ => return Err(self.unreadable()),
        };
        self.at += 1;
        Ok(letter)
    }

    fn unicode(&mut self) -> Read<char> {
        let first = self.utf16()?;
        let letter = if HIGH_SURROGATES.contains(&first) {
            self.word("\\")?;
            let pair = [first, self.utf16()?];
            char::decode_utf16(pair).next().and_then(Result::ok)
        } else {
            char::from_u32(first.into())
        };
        letter.ok_or(self.unreadable())
    }

    fn utf16(&mut self) -> Read<u16> {
        self.word("u")?;
        let mut unit = 0;
        for _ in 0..HEX_DIGITS {
            let digit = self.rest().first().copied().map(char::from);
            let digit = digit.and_then(|digit| digit.to_digit(HEX));
            unit = unit * HEX + digit.ok_or(self.unreadable())?;
            self.at += 1;
        }
        u16::try_from(unit).map_err(|_| self.unreadable())
    }

    fn list(
        &mut self,
        [open, close]: [u8; 2],
        item: &mut dyn FnMut(&mut Self) -> Read<()>,
    ) -> Read<()> {
        self.expect(open)?;
        if self.depth == MOST_DEPTH {
            return Err(self.unreadable());
        }
        if self.takes(close) {
            return Ok(());
        }
        self.depth += 1;
        loop {
            item(self)?;
            if self.takes(close) {
                self.depth -= 1;
                return Ok(());
            }
            self.expect(b',')?;
        }
    }

    pub fn array(&mut self, item: &mut dyn FnMut(&mut Self) -> Read<()>) -> Read<()> {
        self.list(*b"[]", item)
    }

    /// `field` gets each key, and has to read or [skip](Self::skip) its value.
    pub fn object(&mut self, field: &mut dyn FnMut(&mut Self, &str) -> Read<()>) -> Read<()> {
        self.list(*b"{}", &mut |reader| {
            let key = reader.string()?;
            reader.expect(b':')?;
            field(reader, &key)
        })
    }

    pub fn skip(&mut self) -> Read<()> {
        match self.peek() {
            Some(b'"') => self.skip_string(),
            Some(b'{') => self.object(&mut |reader, _| reader.skip()),
            Some(b'[') => self.array(&mut Self::skip),
            Some(b't' | b'f') => self.bool().map(drop),
            Some(b'n') => self.null().map(drop),
            _ => self.number().map(drop),
        }
    }

    /// The text of the field `name` in the object that comes next. It is nearly always the first
    /// one. The object is still to be read after this.
    pub fn tag(&mut self, name: &str) -> Read<Cow<'json, str>> {
        let from = self.at;
        self.expect(b'{')?;
        loop {
            let key = self.string()?;
            self.expect(b':')?;
            if key == name {
                let tag = self.string()?;
                self.at = from;
                return Ok(tag);
            }
            self.skip()?;
            self.expect(b',')?;
        }
    }

    /// What comes next if it is a `T`. Else it is skipped, and there is nothing.
    pub fn attempt<T: FromJson<'json>>(&mut self) -> Read<Option<T>> {
        self.peek();
        let (at, depth) = (self.at, self.depth);
        match T::read(self) {
            Ok(it) => Ok(Some(it)),
            Err(_) => {
                (self.at, self.depth) = (at, depth);
                self.skip().map(|()| None)
            }
        }
    }

    #[doc(hidden)]
    pub fn fill<T: FromJson<'json>>(&mut self, place: &mut Option<T>) -> Read<()> {
        *place = Some(T::read(self)?);
        Ok(())
    }

    /// The value of a field once its object was read.
    #[doc(hidden)]
    pub fn found<T: FromJson<'json>>(&self, value: Option<T>, field: &'static str) -> Read<T> {
        let at = self.at;
        value
            .or_else(T::missing)
            .ok_or(Unreadable::Missing { field, at })
    }
}

/// Any JSON, as it was written.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RawRef<'json>(&'json str);

impl<'json> RawRef<'json> {
    pub fn text(self) -> &'json str {
        self.0
    }
}

impl<'json: 'a, 'a> FromJson<'json> for RawRef<'a> {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        reader.peek();
        let from = reader.at;
        reader.skip()?;
        Ok(Self(&reader.text[from..reader.at]))
    }
}

/// A value with the JSON that it was read from, in one pass. Two are the same when their values are,
/// however they were written.
#[derive(Clone, Copy, Debug)]
pub struct Spanned<'a, T> {
    pub it: T,
    pub raw: RawRef<'a>,
}

impl<T: PartialEq> PartialEq for Spanned<'_, T> {
    fn eq(&self, other: &Self) -> bool {
        self.it == other.it
    }
}

impl<T: Eq> Eq for Spanned<'_, T> {}

impl<'json: 'a, 'a, T: FromJson<'json>> FromJson<'json> for Spanned<'a, T> {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        reader.peek();
        let from = reader.at;
        let it = T::read(reader)?;
        let raw = RawRef(&reader.text[from..reader.at]);
        Ok(Self { it, raw })
    }
}

impl<'json: 'a, 'a> FromJson<'json> for Cow<'a, str> {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        reader.string()
    }
}

impl<'json> FromJson<'json> for String {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        reader.string().map(Cow::into_owned)
    }
}

impl<'json> FromJson<'json> for bool {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        reader.bool()
    }
}

macro_rules! integers {
    ($($integer:ty),*) => {
        $(impl<'json> FromJson<'json> for $integer {
            fn read(reader: &mut Reader<'json>) -> Read<Self> {
                let number = reader.number()?;
                number.parse().map_err(|_| reader.unreadable())
            }
        })*
    };
}
integers!(u32, u64, i64);

impl<'json, T: FromJson<'json>> FromJson<'json> for Option<T> {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        if reader.null()? {
            Ok(None)
        } else {
            T::read(reader).map(Some)
        }
    }

    fn missing() -> Option<Self> {
        Some(None)
    }
}

impl<'json, T: FromJson<'json>> FromJson<'json> for Vec<T> {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        let mut items = Self::new();
        reader.array(&mut |reader| {
            items.push(T::read(reader)?);
            Ok(())
        })?;
        Ok(items)
    }
}

impl<'json, T: FromJson<'json>> FromJson<'json> for BTreeMap<String, T> {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        let mut entries = Self::new();
        reader.object(&mut |reader, key| {
            entries.insert(key.to_owned(), T::read(reader)?);
            Ok(())
        })?;
        Ok(entries)
    }
}

impl<'json, A: FromJson<'json>, B: FromJson<'json>> FromJson<'json> for (A, B) {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        reader.expect(b'[')?;
        let first = A::read(reader)?;
        reader.expect(b',')?;
        let second = B::read(reader)?;
        reader.expect(b']')?;
        Ok((first, second))
    }
}

/// A struct that is read from an object. `field = "key": Type` is for a field with another name than
/// its key, and `field: Type = default` for one that may be missing without being an [`Option`].
#[macro_export]
macro_rules! record {
    ($(#[$meta:meta])* $vis:vis struct $name:ident $(<$life:lifetime>)? {
        $($(#[$about:meta])* $field_vis:vis $field:ident $(= $key:literal)?: $type:ty
            $(= $default:ident)?),* $(,)?
    }) => {
        $(#[$meta])*
        $vis struct $name $(<$life>)? { $($(#[$about])* $field_vis $field: $type),* }

        impl<'json $(: $life, $life)?> $crate::FromJson<'json> for $name $(<$life>)? {
            fn read(reader: &mut $crate::Reader<'json>) -> $crate::Read<Self> {
                $crate::__fields!(reader, [Self], {
                    $($field [$($key)?] $type [$($default)?]),*
                })
            }
        }
    };
}

/// An enum that is read from an object with a field that says which variant it is. It gets one more,
/// `Unknown`, for all that the table does not have. Fields are as in [`record!`].
#[macro_export]
macro_rules! tagged {
    ($(#[$meta:meta])* $vis:vis enum $name:ident $(<$life:lifetime>)? by $tag:literal {
        $($(#[$about:meta])* $text:literal => $variant:ident
            $({ $($field:ident $(= $key:literal)?: $type:ty $(= $default:ident)?),* $(,)? })?
        ),* $(,)?
    }) => {
        $(#[$meta])*
        $vis enum $name $(<$life>)? {
            $($(#[$about])* $variant $({ $($field: $type),* })?,)*
            Unknown,
        }

        impl<'json $(: $life, $life)?> $crate::FromJson<'json> for $name $(<$life>)? {
            fn read(reader: &mut $crate::Reader<'json>) -> $crate::Read<Self> {
                let tag = reader.tag($tag)?;
                $(if tag == $text {
                    return $crate::__fields!(reader, [Self::$variant], {
                        $($($field [$($key)?] $type [$($default)?]),*)?
                    });
                })*
                reader.skip()?;
                Ok(Self::Unknown)
            }
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __fields {
    ($reader:ident, [$($made:tt)+], {
        $($field:ident [$($key:literal)?] $type:ty [$($default:ident)?]),*
    }) => {{
        $(let mut $field = None::<$type>;)*
        $reader.object(&mut |reader, key| match key {
            $($crate::__key!($field $($key)?) => reader.fill(&mut $field),)*
            _ => reader.skip(),
        })?;
        Ok($($made)+ {
            $($field: $crate::__field!(
                $reader, $field, $crate::__key!($field $($key)?) $(, $default)?
            )),*
        })
    }};
}

#[doc(hidden)]
#[macro_export]
macro_rules! __key {
    ($field:ident) => {
        stringify!($field)
    };
    ($field:ident $key:literal) => {
        $key
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __field {
    ($reader:ident, $field:ident, $key:expr) => {
        $reader.found($field, $key)?
    };
    ($reader:ident, $field:ident, $key:expr, default) => {
        $field.unwrap_or_default()
    };
}

#[cfg(test)]
mod tests {
    use proptest::{collection::vec, prelude::*, sample::select};
    use serde_json::{Map, Number, Value, json, value::RawValue};
    use test_case::test_case;

    use super::*;

    const UNREADABLE_AT_3: &str = "unreadable JSON at byte 3";
    const NAME_IS_MISSING: &str = "the field `name` is missing in what ends at byte 2";
    const TYPE_IS_MISSING: &str = "the field `type` is missing in what ends at byte 14";
    const SHAPES_ARE_MISSING: &str = "the field `shapes` is missing in what ends at byte 16";
    /// Pieces that are often almost JSON when they are put together.
    const PIECES: &[&str] = &[
        "{",
        "}",
        "[",
        "]",
        ",",
        ":",
        "\"",
        "\\",
        "\\u",
        "d83d",
        "de00",
        "\\ud83d\\ude00",
        "\\n",
        "\n",
        " ",
        "\0",
        "\u{1f}",
        "é",
        "😀",
        "0",
        "1",
        "-",
        "+",
        ".",
        "e",
        "E5",
        "true",
        "nul",
        "null",
        "\"a\"",
        "\"a\":",
        "plain text",
    ];

    record! {
        #[derive(Debug, PartialEq)]
        struct Person<'a> {
            name: Cow<'a, str>,
            nick: Option<String>,
            age: u64 = default,
            friends: Vec<(String, bool)> = default,
            marks: BTreeMap<String, i64> = default,
        }
    }

    record! {
        #[derive(Debug, PartialEq)]
        struct Pet {
            name: String,
            kind = "type": String,
            is_tame = "tame": bool = default,
        }
    }

    tagged! {
        #[derive(Debug, PartialEq)]
        enum Shape by "kind" {
            "group" => Group { shapes: Vec<Shape>, is_open = "open": bool = default },
            "dot" => Dot,
        }
    }

    /// Reads whatever serde_json reads.
    #[derive(Debug, PartialEq)]
    struct Tree(Value);

    impl<'json> FromJson<'json> for Tree {
        fn read(reader: &mut Reader<'json>) -> Read<Self> {
            let value = match reader.peek() {
                Some(b'"') => Value::String(String::read(reader)?),
                Some(b'{') => {
                    let mut fields = Map::new();
                    reader.object(&mut |reader, key| {
                        fields.insert(key.to_owned(), Self::read(reader)?.0);
                        Ok(())
                    })?;
                    Value::Object(fields)
                }
                Some(b'[') => {
                    let items = Vec::<Self>::read(reader)?.into_iter();
                    Value::Array(items.map(|item| item.0).collect())
                }
                Some(b't' | b'f') => Value::Bool(reader.bool()?),
                Some(b'n') => {
                    reader.null()?;
                    Value::Null
                }
                _ => {
                    let number: Result<Number, _> = reader.number()?.parse();
                    Value::Number(number.map_err(|_| reader.unreadable())?)
                }
            };
            Ok(Self(value))
        }
    }

    fn tree() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::from),
            any::<i64>().prop_map(Value::from),
            any::<u64>().prop_map(Value::from),
            any::<f64>().prop_map(Value::from),
            any::<String>().prop_map(Value::from),
        ];
        leaf.prop_recursive(5, 40, 6, |inner| {
            prop_oneof![
                vec(inner.clone(), 0..6).prop_map(Value::from),
                vec((any::<String>(), inner), 0..6)
                    .prop_map(|fields| Value::Object(fields.into_iter().collect())),
            ]
        })
    }

    /// Whatever the text is, it is read as by serde_json, or refused as there.
    fn assert_as_serde(text: &str) {
        let expected = serde_json::from_str(text).ok();
        assert_eq!(from_str::<Tree>(text).ok().map(|it| it.0), expected);
        let raw = from_str::<RawRef<'_>>(text).ok().map(RawRef::text);
        assert!(raw.is_some() || expected.is_none());
        // Serde also takes half a surrogate pair here, which no text can have.
        let also = serde_json::from_str::<&RawValue>(text);
        assert!(raw.is_none() || raw == also.ok().map(RawValue::get));
    }

    proptest! {
        #[test]
        fn what_serde_writes_is_read_the_same(value in tree()) {
            assert_as_serde(&value.to_string());
            assert_as_serde(&serde_json::to_string_pretty(&value).unwrap());
        }

        #[test]
        fn broken_text_is_refused_as_by_serde(
            value in tree(),
            at in any::<prop::sample::Index>(),
            cut in 0..3_usize,
            piece in select(PIECES),
        ) {
            let mut letters: Vec<char> = value.to_string().chars().collect();
            let at = at.index(letters.len());
            let end = letters.len().min(at + cut);
            letters.splice(at..end, piece.chars());
            assert_as_serde(&letters.iter().collect::<String>());
            assert_as_serde(&letters[..at].iter().collect::<String>());
        }

        #[test]
        fn pieces_of_json_are_read_as_by_serde(pieces in vec(select(PIECES), 0..12)) {
            assert_as_serde(&pieces.concat());
            assert_as_serde(&format!("\"{}\"", pieces.concat()));
        }

        #[test]
        fn any_bytes_are_read_or_refused(bytes in any::<Vec<u8>>()) {
            let expected: Option<Value> = serde_json::from_slice(&bytes).ok();
            prop_assert_eq!(from_slice::<Tree>(&bytes).ok().map(|it| it.0), expected);
        }
    }

    #[test_case(r#""""#, "" ; "empty")]
    #[test_case(r#""seven é and more than one word""#, "seven é and more than one word" ; "without_escapes")]
    #[test_case(r#""\"\\\/\b\f\n\r\t""#, "\"\\/\u{8}\u{c}\n\r\t" ; "short_escapes")]
    #[test_case(r#""a\u00e9\u00E9\u0000b""#, "aéé\0b" ; "unicode_escapes")]
    #[test_case(r#""\ud83d\ude00 and 😀""#, "😀 and 😀" ; "a_surrogate_pair")]
    fn strings_are_read(text: &str, expected: &str) {
        assert_eq!(from_str::<String>(text).unwrap(), expected);
        assert_eq!(from_str::<RawRef<'_>>(text).unwrap().text(), text);
    }

    #[test_case(r#""abc"# ; "without_an_end")]
    #[test_case(r#""abc\"# ; "ends_in_an_escape")]
    #[test_case(r#""\é""# ; "an_escaped_letter")]
    #[test_case(r#""\u+123""# ; "a_sign_in_an_escape")]
    #[test_case(r#""\u12é""# ; "a_letter_in_an_escape")]
    #[test_case(r#""\ud83d""# ; "half_a_pair")]
    #[test_case(r#""\ude00\ud83d""# ; "a_pair_the_wrong_way")]
    #[test_case(r#""\ud83d\u0041""# ; "half_a_pair_and_a_letter")]
    #[test_case("\"a\nb\"" ; "a_bare_line_end")]
    fn bad_strings_are_refused(text: &str) {
        assert!(from_str::<String>(text).is_err());
        assert!(from_str::<RawRef<'_>>(text).is_err());
    }

    #[test_case("18446744073709551615", Some(u64::MAX), None ; "the_largest")]
    #[test_case("-9223372036854775808", None, Some(i64::MIN) ; "the_smallest")]
    #[test_case(" 12 ", Some(12), Some(12) ; "between_blanks")]
    #[test_case("18446744073709551616", None, None ; "too_large")]
    #[test_case("1.0", None, None ; "a_fraction")]
    #[test_case("1e3", None, None ; "an_exponent")]
    #[test_case("01", None, None ; "a_zero_before")]
    #[test_case("+1", None, None ; "a_plus")]
    #[test_case("-", None, None ; "only_a_sign")]
    fn integers_are_exact_or_refused(text: &str, unsigned: Option<u64>, signed: Option<i64>) {
        assert_eq!(from_str(text).ok(), unsigned);
        assert_eq!(from_str(text).ok(), signed);
    }

    #[test]
    fn a_record_takes_what_it_knows() {
        let text = json!({
            "later": { "name": [{}, [], "}", 1.5e-3, null, false] },
            "name": "Tom",
            "nick": null,
            "age": 3,
            "friends": [["Jerry", false]],
            "marks": { "a": -1 },
        });
        let expected = Person {
            name: "Tom".into(),
            nick: None,
            age: 3,
            friends: vec![("Jerry".to_owned(), false)],
            marks: BTreeMap::from([("a".to_owned(), -1)]),
        };
        assert_eq!(from_str(&text.to_string()), Ok(expected));
    }

    #[test]
    fn what_may_be_missing_is_as_by_default() {
        let expected = Person {
            name: "Tom".into(),
            nick: None,
            age: 0,
            friends: Vec::new(),
            marks: BTreeMap::new(),
        };
        assert_eq!(from_str(r#"{"name":"Tom"}"#), Ok(expected));
        let expected = Pet {
            name: "Tom".to_owned(),
            kind: "cat".to_owned(),
            is_tame: false,
        };
        assert_eq!(from_str(r#"{"name":"Tom","type":"cat"}"#), Ok(expected));
    }

    #[test_case(from_str::<Pet>("{}").map(drop), NAME_IS_MISSING ; "in_a_record")]
    #[test_case(from_str::<Pet>(r#"{"name":"Tom"}"#).map(drop), TYPE_IS_MISSING ; "by_its_key")]
    #[test_case(from_str::<Shape>(r#"{"kind":"group"}"#).map(drop), SHAPES_ARE_MISSING ; "in_a_variant")]
    fn a_missing_field_is_an_error(read: Read<()>, expected: &str) {
        assert_eq!(read.unwrap_err().to_string(), expected);
    }

    #[test_case(r#"{"name":null}"# ; "required")]
    #[test_case(r#"{"name":"Tom","age":null}"# ; "with_a_default")]
    fn null_is_only_for_an_option(text: &str) {
        assert!(from_str::<Person<'_>>(text).is_err());
    }

    #[test_case(r#"{"kind":"dot","later":1}"#, Some(Shape::Dot) ; "without_fields")]
    #[test_case(
        r#"{"shapes":[{"kind":"dot"},{"kind":"star"}],"open":true,"kind":"group"}"#,
        Some(Shape::Group { shapes: vec![Shape::Dot, Shape::Unknown], is_open: true });
        "with_the_tag_behind"
    )]
    #[test_case(r#"{"kind":"star","size":[1]}"#, Some(Shape::Unknown) ; "unknown")]
    #[test_case(r#"{"size":1}"#, None ; "without_a_tag")]
    #[test_case(r#"{"kind":1}"#, None ; "with_a_tag_that_is_no_text")]
    #[test_case("[]", None ; "no_object")]
    fn a_tag_says_what_it_is(text: &str, expected: Option<Shape>) {
        assert_eq!(from_str(text).ok(), expected);
    }

    tagged! {
        #[derive(Debug, PartialEq)]
        enum Said<'a> by "kind" {
            "words" => Words { words: Spanned<'a, Vec<String>> },
        }
    }

    #[test]
    fn a_value_keeps_the_text_that_it_was_read_from() {
        let text = r#"{"kind":"words","words": [ "a","b\n" ] }"#;
        let Ok(Said::Words { words }) = from_str(text) else {
            panic!("not read");
        };
        assert_eq!(words.it, ["a", "b\n"]);
        assert_eq!(words.raw.text(), r#"[ "a","b\n" ]"#);
    }

    #[test_case("[true, 1, false]", vec![Some(true), None, Some(false)] ; "what_is_no_bool_is_skipped")]
    #[test_case(r#"[[true, 2], true]"#, vec![None, Some(true)] ; "also_in_depth")]
    fn an_attempt_skips_what_does_not_fit(text: &str, expected: Vec<Option<bool>>) {
        let mut found = Vec::new();
        let mut reader = Reader {
            text,
            at: 0,
            depth: 0,
        };
        reader
            .array(&mut |reader| {
                found.push(reader.attempt()?);
                Ok(())
            })
            .unwrap();
        assert_eq!(found, expected);
    }

    #[test]
    fn an_error_says_where_it_is() {
        let error = from_str::<Vec<bool>>("[1]x").unwrap_err();
        assert_eq!(error, Unreadable::Unexpected { at: 1 });
        let error = from_str::<Vec<u64>>("[1]x").unwrap_err();
        assert_eq!(error.to_string(), UNREADABLE_AT_3);
    }

    #[test]
    fn no_depth_ends_the_stack() {
        let nested = |depth| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        assert!(from_str::<RawRef<'_>>(&nested(MOST_DEPTH)).is_ok());
        assert!(from_str::<RawRef<'_>>(&nested(MOST_DEPTH + 1)).is_err());
        let shapes = r#"{"kind":"group","shapes":["#.repeat(MOST_DEPTH);
        assert!(from_str::<Shape>(&shapes).is_err());
    }
}
