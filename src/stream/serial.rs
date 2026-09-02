//! Serialization, largely in service of streams. This module does not define any realy kinda of
//! format, just the way basic types/objects should be serialized in isolation.

use crate::buffer_queue::BufferQueue;
use std::{borrow::Cow, collections::HashMap, error::Error, fmt::Display, hash::Hash};

/// Inverse of [`Serialize`], parse through bytes to produce a value.
///
/// [`Serialize`]: Serialize
pub trait Deserialize: Sized {
    /// Deserialize a value from the front of a buffer, returning the new value and popping used
    /// bytes from the buffer or an error.
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError>;
}

/// Trait for types which can be serialized for streams.
pub trait Serialize {
    /// Serialize `self` into big endian bytes.
    fn serialize(&self) -> Vec<u8>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SerialError {
    UnexpectedEnd,
    Malformed,
}

impl Display for SerialError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SerialError::UnexpectedEnd => write!(f, "Unexpected end to buffer"),
            SerialError::Malformed => write!(f, "Malformed buffer data"),
        }
    }
}

impl Error for SerialError {}

// Sets are just lists here, maps are list of tuples for serial purposes

impl<K, V> Serialize for HashMap<K, V>
where
    K: Serialize,
    V: Serialize,
{
    fn serialize(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(size_of::<u32>() + self.len() * size_of::<(K, V)>());
        buf.append(&mut (self.len() as u32).serialize());

        for pair in self.into_iter() {
            buf.append(&mut pair.serialize());
        }

        buf
    }
}

impl<K, V> Deserialize for HashMap<K, V>
where
    K: Deserialize + Eq + Hash,
    V: Deserialize,
{
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        let len = u32::deserialize(buf)?;
        let mut map = HashMap::new();

        for _ in 0..len {
            let (key, value) = <(K, V)>::deserialize(buf)?;
            map.insert(key, value);
        }

        Ok(map)
    }
}

// Record like types can just be concatinated

impl<T, U> Serialize for (T, U)
where
    T: Serialize,
    U: Serialize,
{
    fn serialize(&self) -> Vec<u8> {
        let mut buf = self.0.serialize();
        buf.append(&mut self.1.serialize());
        buf
    }
}

impl<T, U> Deserialize for (T, U)
where
    T: Deserialize,
    U: Deserialize,
{
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        let a = T::deserialize(buf)?;
        let b = U::deserialize(buf)?;
        Ok((a, b))
    }
}

// "Lists" should be serialized as a 32 bit unsigned length followed by that many elements.

impl<T> Serialize for &[T]
where
    T: Serialize,
{
    fn serialize(&self) -> Vec<u8> {
        let mut buf = (self.len() as u32).serialize();

        for i in self.into_iter() {
            buf.append(&mut i.serialize());
        }

        buf
    }
}

impl Serialize for &str {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = (self.len() as u32).serialize();
        buf.append(&mut self.as_bytes().to_vec());
        buf
    }
}

impl<T> Serialize for Vec<T>
where
    T: Serialize,
{
    fn serialize(&self) -> Vec<u8> {
        let mut buf = (self.len() as u32).serialize();

        for i in self {
            buf.append(&mut i.serialize());
        }

        buf
    }
}

impl<T> Deserialize for Vec<T>
where
    T: Deserialize,
{
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        let len = u32::deserialize(buf)?;
        let mut v = Vec::with_capacity(len as _);

        for _ in 0..len {
            let i = T::deserialize(buf)?;
            v.push(i);
        }

        Ok(v)
    }
}

impl Deserialize for String {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        let len = u32::deserialize(buf)?;
        let utf8_bytes = buf.look(len as _).ok_or(SerialError::UnexpectedEnd)?;

        Ok(match utf8_bytes {
            Cow::Borrowed(b) => String::from_utf8_lossy(b).into_owned(),
            Cow::Owned(v) => String::from_utf8_lossy_owned(v),
        })
    }
}

impl Serialize for String {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = (self.len() as u32).serialize();
        buf.append(&mut self.to_owned().into_bytes());
        buf
    }
}

// Primitives

impl<T> Serialize for &T
where
    T: Serialize,
{
    fn serialize(&self) -> Vec<u8> {
        (*self).serialize()
    }
}

macro_rules! impl_deserialize_primitive {
    ($prim:ty) => {
        impl Deserialize for $prim {
            fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
                let subslice = buf
                    .look(std::mem::size_of::<$prim>())
                    .ok_or(SerialError::UnexpectedEnd)?;

                let val = <$prim>::from_be_bytes(*subslice.as_array().unwrap());

                Ok(val)
            }
        }
    };
}

macro_rules! impl_serialize_primitive {
    ($prim:ty) => {
        impl Serialize for $prim {
            fn serialize(&self) -> Vec<u8> {
                self.to_be_bytes().to_vec()
            }
        }
    };
}

impl_deserialize_primitive!(f32);
impl_deserialize_primitive!(f64);

impl_deserialize_primitive!(u8);
impl_deserialize_primitive!(u16);
impl_deserialize_primitive!(u32);
impl_deserialize_primitive!(u64);

impl_deserialize_primitive!(i8);
impl_deserialize_primitive!(i16);
impl_deserialize_primitive!(i32);
impl_deserialize_primitive!(i64);

impl_serialize_primitive!(f32);
impl_serialize_primitive!(f64);

impl_serialize_primitive!(u8);
impl_serialize_primitive!(u16);
impl_serialize_primitive!(u32);
impl_serialize_primitive!(u64);

impl_serialize_primitive!(i8);
impl_serialize_primitive!(i16);
impl_serialize_primitive!(i32);
impl_serialize_primitive!(i64);

#[cfg(test)]
mod tests {
    use crate::stream::serial::{Deserialize, Serialize};
    use std::collections::HashMap;

    macro_rules! test_roundtrip {
        ($name:ident, $t:ty, $values:expr) => {
            #[test]
            fn $name() {
                let values: [$t; _] = $values;

                for value in values {
                    let mut buf = $crate::buffer_queue::BufferQueue::new();
                    buf.stitch(value.serialize());
                    let recreated = <$t>::deserialize(&mut buf).unwrap();
                    assert_eq!(value, recreated);
                }
            }
        };
    }

    test_roundtrip!(roundtrip_u8, u8, [0, 13, 128]);
    test_roundtrip!(roundtrip_u16, u16, [0, 13, 1231, 2339]);
    test_roundtrip!(roundtrip_u32, u32, [0, 13, 1231, 2339]);
    test_roundtrip!(roundtrip_u64, u64, [0, 13, 1231, 2339]);

    test_roundtrip!(roundtrip_i8, i8, [0, -13, -124]);
    test_roundtrip!(roundtrip_i16, i16, [0, -13, 1231, -2339]);
    test_roundtrip!(roundtrip_i32, i32, [0, -13, 1231, -2339]);
    test_roundtrip!(roundtrip_i64, i64, [0, -13, 1231, -2339]);

    test_roundtrip!(roundtrip_f32, f32, [0.0, 0.12, -12.3456]);
    test_roundtrip!(roundtrip_f64, f64, [0.0, 0.12, -12.3456]);

    test_roundtrip!(
        roundtrip_tuple,
        (i32, f64),
        [(23, 33.2211), (0, 0.001), (-23, f64::INFINITY)]
    );

    test_roundtrip!(
        roundtrip_string,
        String,
        ["hello".to_string(), "another string".to_string()]
    );

    test_roundtrip!(roundtrip_vec, Vec<i32>, [vec![12, -3, 123], vec![]]);

    test_roundtrip!(roundtrip_map, HashMap<String, i32>, [
        HashMap::from([("key1".to_string(), 32), ("key2".to_string(), 3), ("hi :D".to_string(), -123)]),
        HashMap::new()
    ]);
}
