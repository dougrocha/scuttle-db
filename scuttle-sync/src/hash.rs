//! Whether two replicas hold the same history of an origin.
//!
//! Each op's `content` hashes its body together with the hash of the op before it, so
//! one head stands for the whole history before it. Two replicas holding different ops
//! under one ID, which a restored backup or a cloned disk leaves behind, disagree at
//! their heads even when their seqs and stamps match.

use std::{borrow::Cow, fmt};

use sha2::{Digest as _, Sha256};

use crate::{ReplicaId, Stamp};

/// What an op's body is hashed as.
pub trait Body {
    fn bytes(&self) -> Cow<'_, [u8]>;
}

impl Body for &str {
    fn bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self.as_bytes())
    }
}

impl Body for String {
    fn bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self.as_bytes())
    }
}

impl Body for Vec<u8> {
    fn bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self)
    }
}

/// A SHA-256 hash.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Digest([u8; 32]);

impl Digest {
    /// What the first op of an origin follows.
    pub const ZERO: Self = Self([0; 32]);

    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    fn of(parts: &[&[u8]]) -> Self {
        let mut hasher = Sha256::new();
        for part in parts {
            hasher.update(part);
        }
        Self(hasher.finalize().into())
    }

    /// An op's content: its body, chained to the op before it.
    pub fn content(prev: &Self, body: &[u8]) -> Self {
        Self::of(&[&prev.0, body])
    }
}

/// What a head's hash is taken over.
fn message(origin: ReplicaId, seq: u64, stamp: Stamp, content: &Digest) -> Vec<u8> {
    let mut out = Vec::with_capacity(160);
    out.extend_from_slice(b"scuttle-sync op v1\0");
    out.extend_from_slice(origin.as_bytes());
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(&stamp.wall_ms().to_be_bytes());
    out.extend_from_slice(&stamp.counter().to_be_bytes());
    out.extend_from_slice(stamp.replica().as_bytes());
    out.extend_from_slice(&content.0);
    out
}

pub(crate) fn hash_head(origin: ReplicaId, seq: u64, stamp: Stamp, content: &Digest) -> Digest {
    Digest::of(&[&message(origin, seq, stamp, content)])
}

fn hex(bytes: &[u8], f: &mut fmt::Formatter<'_>) -> fmt::Result {
    bytes.iter().try_for_each(|b| write!(f, "{b:02x}"))
}

pub(crate) fn parse_hex<const N: usize>(s: &str) -> Option<[u8; N]> {
    if s.len() != N * 2
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let mut out = [0; N];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        hex(&self.0, f)
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        hex(&self.0[..4], f)
    }
}

impl std::str::FromStr for Digest {
    type Err = crate::ParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_hex(s)
            .map(Self)
            .ok_or_else(|| crate::ParseError::new("digest", s))
    }
}
