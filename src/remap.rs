//! A hash map implementation based on FNV-1a for the purposes of being easily implementable in
//! other languages such that those codebases may interop with this one.
//!
//! As such the hashing algorithm, its use, and its implementation are all design choices and part
//! of the spec, rather than implementation details. So consider changes to the hashing or its uses,
//! or anything which affects the values of hashing or how collisions would be handled, a breaking
//! change.

use std::{collections::HashMap, error::Error, fmt::Display};

/// A map type with a known and guaranteed implementation using FNV-1a, with immutable elements once
/// inserted into the map. Keys rely on the [`MapKey`] trait rather than [`Hash`]. Access to
/// elements is not performed with the initial key, instead that given key is used to create a new
/// hash which is returned and should then be used as the key to the value from then on.
///
/// The returned hashes are stateful, and depending on the state of the [`Remap`] at the time of
/// insertion remapped keys may vary in value, but this variability is deterministic, the same key
/// and same [`Remap`] shoudl produce _exactly_ the same remapped key and the method by which this
/// is done is considered a design decision, and thus a breaking change to modify.
///
/// [`MapKey`]: MapKey
/// [`Hash`] std::hash::Hash
#[derive(Debug, Clone)]
pub struct Remap<V> {
    map: HashMap<u32, V>,
    // map: BTreeMap<u32, V>,
}

impl<V> Remap<V>
where
    V: Sized,
{
    /// Create a new empty [`Remap`].
    ///
    /// [`Remap`]: Remap
    pub fn new() -> Remap<V> {
        Remap {
            map: HashMap::new(),
        }
    }

    /// Insert a new element with the given key, returning the remapped key (a `u32`). If the
    /// [`Remap`] runs out of value key hashes then this function returns an [`Err`], presently the
    /// number of value keys is the same as the number of value of a `u32`, so 2^32.
    ///
    /// This function will not overwrite existing elements, nor is there a way to do so with this
    /// [`Remap`]. Instead this function _assumes_ that all insertions are for unique keys, and upon
    /// finding a collision will modify the hash to accomodate, which is why the returned `u32` is
    /// important.
    ///
    /// [`Err`]: Result::Err
    /// [`Remap`]: Remap
    pub fn insert<K>(&mut self, key: &K, value: V) -> Result<u32, RemapError>
    where
        K: MapKey,
    {
        if self.map.len() >= u32::MAX as _ {
            return Err(RemapError::OutOfKeys);
        }

        let mut key_hash = key.hash_key();

        // find the next available unique key
        while self.map.contains_key(&key_hash) {
            key_hash += 1;
        }

        self.map.insert(key_hash, value);
        Ok(key_hash)
    }

    /// Remove a key-value pair if it exists.
    #[inline]
    pub fn remove(&mut self, remapped_key: &u32) {
        let _ = self.map.remove(remapped_key);
    }

    /// Get an element from the [`Remap`] by its remapped key, if it exists.
    ///
    /// [`Remap`]: Remap
    #[inline]
    pub fn get(&self, remapped_key: &u32) -> Option<&V> {
        self.map.get(remapped_key)
    }
}

/// Compute a 32 bit FNV-1a hash of the given byte slice. Changes to this function which affect the
/// resulting hashes should be considered breaking.
fn compute_hash(data: &[u8]) -> u32 {
    const FNV_OFFSET_BASIS: u32 = 0x811C9DC5;
    const FNV_PRIME: u32 = 0x01000193;

    // Constants and FNV-1a algorithm pulled from RFC 9923 (found here:
    // 'https://datatracker.ietf.org/doc/rfc9923/') of course after finding that in the cited
    // sources for this wiki article: 'https://en.wikipedia.org/wiki/Fowler–Noll–Vo_hash_function',
    // with this page also being of potential use:
    // 'https://en.wikipedia.org/wiki/Non-cryptographic_hash_function'

    data.into_iter().fold(FNV_OFFSET_BASIS, |acc, i| {
        (acc ^ *i as u32).wrapping_mul(FNV_PRIME)
    })
}

/// A trait for the ability of types to be converted into a _consistant_ byte representation, which
/// is then hashed.
pub trait MapKey {
    /// Represent the [`MapKey`] as bytes.
    ///
    /// [`MapKey`]: MapKey
    fn hash_bytes(&self) -> &[u8];

    /// Compute the hash of the output of [`hash_bytes`]. This function should probably always be
    /// left as default to allow for the hashing to be as consistant as possible, override with
    /// care.
    ///
    /// [`hash_bytes`]: MapKey::hash_bytes
    #[inline]
    fn hash_key(&self) -> u32 {
        compute_hash(self.hash_bytes())
    }
}

impl MapKey for String {
    #[inline]
    fn hash_bytes(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl MapKey for &str {
    #[inline]
    fn hash_bytes(&self) -> &[u8] {
        self.as_bytes()
    }
}

/// Errors which may occur in a [`Remap`].
///
/// [`Remap`]: Remap
#[derive(Debug)]
pub enum RemapError {
    /// The number of possible keys has been exhausted.
    OutOfKeys,
}

impl Display for RemapError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RemapError::OutOfKeys => write!(f, "`Remap` ran out of keys"),
        }
    }
}

impl Error for RemapError {}
