//! Luau declarations for Rust types, so that a contract is written down once.

use std::{collections::BTreeMap, fmt, marker::PhantomData, ops::Deref};

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{MapAccess, SeqAccess, Visitor},
};
use serde_json::Value as Json;

/// The named types that a contract mentions, in the order they were first needed.
#[derive(Debug, Default)]
pub struct Types {
    declared: Vec<(&'static str, String)>,
}

impl Types {
    /// Declares a type once. `body` may declare others, which then come first.
    pub fn declare(
        &mut self,
        name: &'static str,
        docs: &[&str],
        body: impl FnOnce(&mut Self) -> String,
    ) -> String {
        if !self.declared.iter().any(|(declared, _)| *declared == name) {
            let body = body(self);
            let docs = comments(docs, "");
            self.declared
                .push((name, format!("{docs}export type {name} = {body}\n")));
        }
        name.to_owned()
    }

    #[must_use]
    pub fn into_declarations(self) -> Vec<String> {
        self.declared.into_iter().map(|(_, text)| text).collect()
    }
}

pub(crate) fn comments(docs: &[&str], indent: &str) -> String {
    docs.iter()
        .map(|line| format!("{indent}-- {}\n", line.trim()))
        .collect()
}

/// A Rust type that plugins see, and what they see.
pub trait LuauType {
    fn luau(types: &mut Types) -> String;
}

macro_rules! primitives {
    ($($rust:ty => $luau:literal),* $(,)?) => {
        $(impl LuauType for $rust {
            fn luau(_: &mut Types) -> String {
                $luau.to_owned()
            }
        })*
    };
}

primitives! {
    String => "string",
    bool => "boolean",
    u64 => "number",
    () => "()",
    Json => "unknown",
}

impl<T: LuauType> LuauType for Option<T> {
    fn luau(types: &mut Types) -> String {
        format!("{}?", T::luau(types))
    }
}

impl<T: LuauType> LuauType for List<T> {
    fn luau(types: &mut Types) -> String {
        format!("{{ {} }}", T::luau(types))
    }
}

impl<T: LuauType> LuauType for BTreeMap<String, T> {
    fn luau(types: &mut Types) -> String {
        format!("{{ [string]: {} }}", T::luau(types))
    }
}

/// A list from Lua, where an empty one looks like an empty map.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct List<T>(pub Vec<T>);

impl<T> Default for List<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T> Deref for List<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        &self.0
    }
}

impl<T> FromIterator<T> for List<T> {
    fn from_iter<I: IntoIterator<Item = T>>(items: I) -> Self {
        Self(items.into_iter().collect())
    }
}

impl<T: Serialize> Serialize for List<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for List<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Items<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for Items<T> {
            type Value = List<T>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a list")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<List<T>, A::Error> {
                let mut list = Vec::new();
                while let Some(item) = items.next_element()? {
                    list.push(item);
                }
                Ok(List(list))
            }

            fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<List<T>, A::Error> {
                match entries.next_key::<String>()? {
                    None => Ok(List::default()),
                    Some(key) => Err(serde::de::Error::custom(format!(
                        "expected a list, found the key '{key}'"
                    ))),
                }
            }
        }

        deserializer.deserialize_any(Items(PhantomData))
    }
}

/// A struct that crosses between Rust and Luau. Its comments go along.
macro_rules! shared {
    ($(#[doc = $doc:literal])* pub struct $name:ident {
        $($(#[doc = $about:literal])* $field:ident: $kind:ty),* $(,)?
    }) => {
        $(#[doc = $doc])*
        #[derive(Clone, Debug, serde::Deserialize, PartialEq, serde::Serialize)]
        #[serde(deny_unknown_fields)]
        pub struct $name { $($(#[doc = $about])* pub $field: $kind),* }

        impl $crate::LuauType for $name {
            fn luau(types: &mut $crate::Types) -> String {
                types.declare(stringify!($name), &[$($doc),*], |types| {
                    let mut body = String::from("{\n");
                    $(
                        body.push_str(&$crate::luau::comments(&[$($about),*], "  "));
                        let kind = <$kind as $crate::LuauType>::luau(types);
                        body.push_str(&format!("  read {}: {kind},\n", stringify!($field)));
                    )*
                    body.push('}');
                    body
                })
            }
        }
    };
    ($(#[doc = $doc:literal])* pub enum $name:ident { $($variant:ident = $text:literal),* $(,)? }) => {
        $(#[doc = $doc])*
        #[derive(Clone, Copy, Debug, serde::Deserialize, Eq, PartialEq, serde::Serialize)]
        pub enum $name { $(#[serde(rename = $text)] $variant),* }

        impl $crate::LuauType for $name {
            fn luau(types: &mut $crate::Types) -> String {
                types.declare(stringify!($name), &[$($doc),*], |_| {
                    [$(concat!("'", $text, "'")),*].join(" | ")
                })
            }
        }
    };
}
pub(crate) use shared;
