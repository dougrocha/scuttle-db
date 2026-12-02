//! Who made an edit and when: replica IDs, stamps and the hybrid logical clock.
//!
//! Wall clocks on two machines disagree, and one can jump backwards (NTP, a dead
//! battery, a person changing the time). Ordering edits by wall time alone would let a
//! later edit lose to an earlier one, or give two edits the same time.
//!
//! A hybrid logical clock (Kulkarni et al., 2014) keeps the wall time when it can and a
//! counter when it can't:
//!
//! - A new stamp uses the current wall time if it's ahead of the last stamp, and
//!   otherwise the last stamp's time with the counter raised. So stamps from one
//!   replica only ever go up.
//! - On seeing another replica's stamp, the clock moves up to it. So the next local
//!   stamp is after every edit this replica has seen, even one from a machine whose
//!   clock runs fast.
//! - The replica ID breaks the last tie, so no two replicas ever issue the same stamp.

use std::{
    fmt,
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

/// One replica's identity: 32 random bytes, made once and never reused.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReplicaId([u8; 32]);

impl ReplicaId {
    /// A new random ID.
    ///
    /// # Panics
    ///
    /// If the operating system has no random source.
    pub fn random() -> Self {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).expect("the operating system has no random source");
        Self(bytes)
    }

    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for ReplicaId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

impl fmt::Debug for ReplicaId {
    /// The first 8 hex characters, like a short git hash.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0[..4].iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

/// Text that isn't a [`ReplicaId`] or a [`Stamp`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {what}: {text:?}")]
pub struct ParseError {
    what: &'static str,
    text: String,
}

impl ParseError {
    pub(crate) fn new(what: &'static str, text: &str) -> Self {
        Self {
            what,
            text: text.to_owned(),
        }
    }
}

impl FromStr for ReplicaId {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Self, ParseError> {
        crate::hash::parse_hex(s)
            .map(Self)
            .ok_or_else(|| ParseError::new("replica id", s))
    }
}

/// When an edit happened, in a form every replica orders the same way.
///
/// Ordered by wall time, then counter, then replica (the derive uses field order). The
/// text form keeps that order when compared as plain strings, so a database can sort
/// and compare stamps stored as text.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Stamp {
    wall_ms: u64,
    counter: u32,
    replica: ReplicaId,
}

impl Stamp {
    pub const fn new(wall_ms: u64, counter: u32, replica: ReplicaId) -> Self {
        Self {
            wall_ms,
            counter,
            replica,
        }
    }

    /// Milliseconds since 1970 by the clock of the replica that made it, or later.
    pub const fn wall_ms(&self) -> u64 {
        self.wall_ms
    }

    pub const fn counter(&self) -> u32 {
        self.counter
    }

    pub const fn replica(&self) -> ReplicaId {
        self.replica
    }
}

impl fmt::Display for Stamp {
    /// `0000019ad1f3c2a8.00000003.<64 hex chars>`: fixed width, so it sorts as text.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:016x}.{:08x}.{}",
            self.wall_ms, self.counter, self.replica
        )
    }
}

impl fmt::Debug for Stamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}@{:?}", self.wall_ms, self.counter, self.replica)
    }
}

impl FromStr for Stamp {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Self, ParseError> {
        let error = || ParseError {
            what: "stamp",
            text: s.to_owned(),
        };
        let mut parts = s.split('.');
        let (Some(wall), Some(counter), Some(replica), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(error());
        };
        if wall.len() != 16 || counter.len() != 8 || !is_lower_hex(wall) || !is_lower_hex(counter) {
            return Err(error());
        }
        Ok(Self {
            wall_ms: u64::from_str_radix(wall, 16).map_err(|_| error())?,
            counter: u32::from_str_radix(counter, 16).map_err(|_| error())?,
            replica: replica.parse().map_err(|_| error())?,
        })
    }
}

/// Serialized as text, both so JSON stays readable and so either type can be a JSON
/// map key (a version vector is a map keyed by replica).
macro_rules! serde_as_text {
    ($type:ty, $expecting:literal) => {
        impl Serialize for $type {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }

        impl<'de> Deserialize<'de> for $type {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct Visitor;
                impl de::Visitor<'_> for Visitor {
                    type Value = $type;
                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        f.write_str($expecting)
                    }
                    fn visit_str<E: de::Error>(self, s: &str) -> Result<$type, E> {
                        s.parse().map_err(E::custom)
                    }
                }
                deserializer.deserialize_str(Visitor)
            }
        }
    };
}

serde_as_text!(ReplicaId, "a replica id: 64 hex characters");
serde_as_text!(crate::Digest, "a digest: 64 hex characters");
serde_as_text!(Stamp, "a stamp: wall.counter.replica in hex");

/// A hybrid logical clock for one replica.
///
/// Persist [`Clock::last`] with every write and [`Clock::resume`] from it on start, so
/// a restart can't issue a stamp at or below one already used.
#[derive(Debug, Clone)]
pub struct Clock {
    last: Stamp,
}

impl Clock {
    /// A clock that has issued nothing yet.
    pub const fn new(replica: ReplicaId) -> Self {
        Self {
            last: Stamp::new(0, 0, replica),
        }
    }

    /// Carry on from the last stamp this replica issued or saw.
    pub const fn resume(last: Stamp) -> Self {
        Self { last }
    }

    pub const fn replica(&self) -> ReplicaId {
        self.last.replica
    }

    /// The newest stamp issued or seen, with this replica's ID. The next stamp will be
    /// after it.
    pub const fn last(&self) -> Stamp {
        self.last
    }

    /// A stamp for a new edit made at wall time `now_ms`. Always after every stamp this
    /// clock has issued or seen, even if `now_ms` went backwards.
    pub fn tick(&mut self, now_ms: u64) -> Stamp {
        let last = &mut self.last;
        if now_ms > last.wall_ms {
            last.wall_ms = now_ms;
            last.counter = 0;
        } else if let Some(counter) = last.counter.checked_add(1) {
            last.counter = counter;
        } else {
            // Four billion edits within one millisecond: borrow the next millisecond.
            last.wall_ms = last.wall_ms.saturating_add(1);
            last.counter = 0;
        }
        self.last
    }

    /// [`Clock::tick`] at the system's current time.
    pub fn tick_now(&mut self) -> Stamp {
        self.tick(now_ms())
    }

    /// Note a stamp from elsewhere, so the next local stamp comes after it.
    ///
    /// A replica whose clock runs far ahead drags every clock it meets ahead with it.
    /// Rejecting its stamps instead would leave its edits unmergeable, so they're
    /// accepted: wall time is a hint for ordering here, not a fact.
    pub fn observe(&mut self, seen: &Stamp) {
        self.observe_at(seen, now_ms());
    }

    /// [`Clock::observe`] as if the system clock read `now_ms`. A stamp more than
    /// [`MAX_DRIFT_MS`] ahead of it is ignored, so one peer with a broken clock can't
    /// push every later edit of this replica into the far future.
    pub fn observe_at(&mut self, seen: &Stamp, now_ms: u64) {
        if seen.wall_ms > now_ms.saturating_add(MAX_DRIFT_MS) {
            return;
        }
        if (seen.wall_ms, seen.counter) > (self.last.wall_ms, self.last.counter) {
            self.last.wall_ms = seen.wall_ms;
            self.last.counter = seen.counter;
        }
    }

    /// Keep counting under a new replica ID, after [`crate::OpLog::rebirth`].
    pub const fn rename(&mut self, replica: ReplicaId) {
        self.last.replica = replica;
    }
}

/// How far ahead of this replica's clock an observed stamp may be: one day.
pub const MAX_DRIFT_MS: u64 = 24 * 60 * 60 * 1000;

fn is_lower_hex(s: &str) -> bool {
    s.bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Milliseconds since 1970 by the system clock; 0 if the clock is before 1970.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: ReplicaId = ReplicaId::from_bytes([0xaa; 32]);
    const B: ReplicaId = ReplicaId::from_bytes([0xbb; 32]);

    #[test]
    fn stamps_only_go_up_when_the_wall_clock_goes_back() {
        let mut clock = Clock::new(A);
        let first = clock.tick(1_000);
        let second = clock.tick(400);
        let third = clock.tick(400);
        assert!(first < second && second < third);
        assert_eq!(second.wall_ms(), 1_000);
        assert_eq!(clock.tick(2_000), Stamp::new(2_000, 0, A));
    }

    #[test]
    fn a_stamp_comes_after_everything_seen() {
        let mut fast = Clock::new(B);
        let ahead = fast.tick(9_000);
        let mut slow = Clock::new(A);
        slow.tick(1_000);
        slow.observe(&ahead);
        let next = slow.tick(1_001);
        assert!(next > ahead);
        assert_eq!(next.replica(), A);
    }

    #[test]
    fn counter_overflow_borrows_the_next_millisecond() {
        let mut clock = Clock::resume(Stamp::new(5, u32::MAX, A));
        assert_eq!(clock.tick(5), Stamp::new(6, 0, A));
    }

    #[test]
    fn text_form_round_trips_and_sorts_like_stamps() {
        let mut stamps = [
            Stamp::new(0x19a_d1f3_c2a8, 3, B),
            Stamp::new(0x19a_d1f3_c2a8, 3, A),
            Stamp::new(2, 0, B),
            Stamp::new(0x19a_d1f3_c2a8, 0x10, A),
        ];
        for stamp in stamps {
            assert_eq!(stamp.to_string().parse::<Stamp>(), Ok(stamp));
        }
        let mut texts: Vec<String> = stamps.iter().map(ToString::to_string).collect();
        stamps.sort();
        texts.sort();
        assert_eq!(
            texts,
            stamps.iter().map(ToString::to_string).collect::<Vec<_>>()
        );
    }

    #[test]
    fn bad_text_is_refused() {
        assert!("".parse::<Stamp>().is_err());
        assert!("1.2.3".parse::<Stamp>().is_err());
        assert!("zz".repeat(16).parse::<ReplicaId>().is_err());
        assert!("ab".repeat(15).parse::<ReplicaId>().is_err());
    }

    #[test]
    fn a_stamp_from_far_in_the_future_is_not_followed() {
        let me = ReplicaId::from_bytes([1; 32]);
        let mut clock = Clock::new(me);
        clock.observe_at(
            &Stamp::new(u64::MAX, u32::MAX, ReplicaId::from_bytes([2; 32])),
            1_000,
        );
        assert_eq!(clock.tick(1_000).wall_ms(), 1_000);
        clock.observe_at(
            &Stamp::new(1_000 + MAX_DRIFT_MS, 7, ReplicaId::from_bytes([2; 32])),
            1_000,
        );
        assert_eq!(clock.tick(1_000), Stamp::new(1_000 + MAX_DRIFT_MS, 8, me));
    }

    #[test]
    fn only_the_canonical_text_parses() {
        let id = "aa".repeat(32);
        assert!(id.parse::<ReplicaId>().is_ok());
        assert!(id.to_uppercase().parse::<ReplicaId>().is_err());
        assert!(
            format!("+a{}", "aa".repeat(31))
                .parse::<ReplicaId>()
                .is_err()
        );
        assert!(
            format!("+000000000000001.00000000.{id}")
                .parse::<Stamp>()
                .is_err()
        );
    }
}
