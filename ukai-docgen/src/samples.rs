//! Values of a type, made from its `Deserialize` alone, so that nobody has to write them down and
//! none is forgotten.

use std::collections::HashMap;
use std::slice::Iter;

use color_eyre::eyre::Result;
use serde::de::value::{Error, StrDeserializer};
use serde::de::{
    DeserializeOwned, DeserializeSeed, Deserializer, EnumAccess, Error as _, IntoDeserializer,
    MapAccess, SeqAccess, VariantAccess, Visitor,
};
use serde::forward_to_deserialize_any;

/// Far more than it takes to get around to each variant of an enum that is deep within others.
const TRIES_WITHOUT_NEWS: usize = 10_000;
/// Also JSON itself, for what is passed on unread.
const TEXT: &str = "1";
/// How `serde_json` asks for JSON that it does not read.
const RAW: &str = "$serde_json::private::RawValue";
const OPTION: &str = "Option";
const OPTION_STATES: usize = 2;

/// An enum with its variant, or nothing and a struct. Then the field, if it has a name.
type Place = [&'static str; 3];

/// Values that together have each variant of each enum, and each option with and without a value,
/// wherever `T` has them.
pub fn every<T: DeserializeOwned>() -> Result<Vec<T>> {
    let mut maker = Maker::default();
    let mut found = vec![T::deserialize(&mut maker)?];
    let mut tries = 0;
    while tries < TRIES_WITHOUT_NEWS {
        maker.place = Place::default();
        maker.is_news = false;
        let value = T::deserialize(&mut maker)?;
        tries += 1;
        if maker.is_news {
            found.push(value);
            tries = 0;
        }
    }
    Ok(found)
}

/// Takes another alternative each time that it comes to the same place.
#[derive(Default)]
struct Maker {
    place: Place,
    turns: HashMap<(Place, &'static str), usize>,
    is_news: bool,
}

impl Maker {
    fn turn(&mut self, kind: &'static str, alternatives: usize) -> usize {
        let turns = self.turns.entry((self.place, kind)).or_default();
        let turn = *turns;
        *turns += 1;
        self.is_news |= turn < alternatives;
        turn % alternatives
    }

    fn fields(&mut self, owner: [&'static str; 2], names: &'static [&'static str]) -> Entries<'_> {
        Entries {
            maker: self,
            owner,
            names: names.iter(),
            name: "",
        }
    }
}

impl<'de> Deserializer<'de> for &mut Maker {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let [of, owner, field] = self.place;
        Err(Error::custom(format!(
            "no sample for {} in {of} {owner} {field}",
            &visitor as &dyn serde::de::Expected
        )))
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_bool(true)
    }

    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_u8(1)
    }

    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_u16(1)
    }

    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_u32(1)
    }

    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_u64(1)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_str(TEXT)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_str(TEXT)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.turn(OPTION, OPTION_STATES) {
            0 => visitor.visit_some(self),
            _ => visitor.visit_none(),
        }
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_tuple(1, visitor)
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        left: usize,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_seq(Items { maker: self, left })
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let [of, owner, _] = self.place;
        visitor.visit_map(self.fields([of, owner], &[TEXT]))
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        if name == RAW {
            return visitor.visit_map(self.fields(["", RAW], &[RAW]));
        }
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_map(self.fields(["", name], fields))
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        let variant = variants[self.turn(name, variants.len())];
        self.place = [name, variant, ""];
        visitor.visit_enum(self)
    }

    forward_to_deserialize_any! {
        i8 i16 i32 i64 i128 u128 f32 f64 char bytes byte_buf unit unit_struct tuple_struct
        identifier ignored_any
    }
}

impl<'de> EnumAccess<'de> for &mut Maker {
    type Error = Error;
    type Variant = Self;

    fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Self), Error> {
        let [_, variant, _] = self.place;
        Ok((seed.deserialize(key(variant))?, self))
    }
}

impl<'de> VariantAccess<'de> for &mut Maker {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Error> {
        Ok(())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, Error> {
        seed.deserialize(self)
    }

    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_tuple(len, visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        let [name, variant, _] = self.place;
        visitor.visit_map(self.fields([name, variant], fields))
    }
}

struct Items<'a> {
    maker: &'a mut Maker,
    left: usize,
}

impl<'de> SeqAccess<'de> for Items<'_> {
    type Error = Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Error> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        seed.deserialize(&mut *self.maker).map(Some)
    }
}

struct Entries<'a> {
    maker: &'a mut Maker,
    owner: [&'static str; 2],
    names: Iter<'static, &'static str>,
    name: &'static str,
}

impl<'de> MapAccess<'de> for Entries<'_> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        let Some(name) = self.names.next() else {
            return Ok(None);
        };
        self.name = name;
        seed.deserialize(key(name)).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Error> {
        let [of, owner] = self.owner;
        self.maker.place = [of, owner, self.name];
        seed.deserialize(&mut *self.maker)
    }
}

fn key(name: &'static str) -> StrDeserializer<'static, Error> {
    name.into_deserializer()
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use serde_json::{json, to_value};

    use super::every;

    #[derive(Deserialize, Serialize)]
    enum Outer {
        Plain,
        Holds(Option<Inner>),
    }

    #[derive(Deserialize, Serialize)]
    enum Inner {
        First { size: Option<u32> },
        Second([u8; 2]),
    }

    #[test]
    fn samples_have_each_alternative_once() {
        assert_eq!(
            to_value(every::<Outer>().unwrap()).unwrap(),
            json!([
                "Plain",
                { "Holds": { "First": { "size": 1 } } },
                { "Holds": null },
                { "Holds": { "Second": [1, 1] } },
                { "Holds": { "First": { "size": null } } },
            ])
        );
    }
}
