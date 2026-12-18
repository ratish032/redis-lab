//! The key-value store, with keys that can expire.
//!
//! Expired keys are removed in two ways, like Redis:
//! - Lazily: any command that touches an expired key deletes it first, so a
//!   client never sees an expired value.
//! - Periodically: a background task calls `sweep` every 100 ms, so expired
//!   keys that nobody reads again don't stay in memory forever.
//!
//! To make the sweep cheap, keys with a time limit are also kept in
//! `expiries`, a list sorted by expiry time. The sweep only looks at the front
//! of that list, where the keys that expired first are.
//!
//! Every method takes `now` as an argument instead of reading the clock
//! itself. That lets the tests pretend time has passed without waiting.

use std::collections::{BTreeSet, HashMap};
use std::time::Instant;

struct Entry {
    value: Vec<u8>,
    expires_at: Option<Instant>,
}

impl Entry {
    fn is_expired(&self, now: Instant) -> bool {
        matches!(self.expires_at, Some(t) if t <= now)
    }
}

#[derive(Default)]
pub struct Store {
    data: HashMap<Vec<u8>, Entry>,
    /// (expiry time, key) for every key that has one, sorted by time.
    expiries: BTreeSet<(Instant, Vec<u8>)>,
}

/// Why INCR failed.
#[derive(Debug, PartialEq, Eq)]
pub enum IncrError {
    NotAnInteger,
    Overflow,
}

/// Most expired keys one sweep removes, so it never holds the lock for long.
/// Anything left over is removed by the next sweep.
const SWEEP_LIMIT: usize = 1000;

impl Store {
    pub fn new() -> Store {
        Store::default()
    }

    /// The value of `key`, or `None` if it is missing or expired.
    pub fn get(&mut self, key: &[u8], now: Instant) -> Option<Vec<u8>> {
        self.live_entry(key, now).map(|e| e.value.clone())
    }

    pub fn exists(&mut self, key: &[u8], now: Instant) -> bool {
        self.live_entry(key, now).is_some()
    }

    /// Store `value` under `key`, replacing any old value and its time limit.
    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>, expires_at: Option<Instant>) {
        self.remove(&key);
        if let Some(t) = expires_at {
            self.expiries.insert((t, key.clone()));
        }
        self.data.insert(key, Entry { value, expires_at });
    }

    /// Delete `key`. Returns true if it existed and had not expired.
    pub fn delete(&mut self, key: &[u8], now: Instant) -> bool {
        match self.remove(key) {
            Some(entry) => !entry.is_expired(now),
            None => false,
        }
    }

    /// Add `delta` to the number stored in `key` (a missing key counts as 0).
    /// The key keeps its time limit, as in Redis.
    pub fn incr_by(&mut self, key: &[u8], delta: i64, now: Instant) -> Result<i64, IncrError> {
        let current = match self.live_entry(key, now) {
            Some(entry) => parse_int(&entry.value).ok_or(IncrError::NotAnInteger)?,
            None => 0,
        };
        let new = current.checked_add(delta).ok_or(IncrError::Overflow)?;
        let text = new.to_string().into_bytes();
        match self.data.get_mut(key) {
            Some(entry) => entry.value = text,
            None => self.set(key.to_vec(), text, None),
        }
        Ok(new)
    }

    /// Remove keys whose time is up. Returns how many were removed.
    pub fn sweep(&mut self, now: Instant) -> usize {
        let mut removed = 0;
        while removed < SWEEP_LIMIT {
            // The first item in the sorted list expires soonest.
            match self.expiries.first() {
                Some((t, _)) if *t <= now => {
                    let (_, key) = self.expiries.pop_first().expect("list is not empty");
                    self.data.remove(&key);
                    removed += 1;
                }
                _ => break,
            }
        }
        removed
    }

    /// Number of keys stored, including expired ones not yet removed.
    #[cfg(test)]
    fn stored_len(&self) -> usize {
        self.data.len()
    }

    /// Find `key`, deleting it first if its time is up.
    fn live_entry(&mut self, key: &[u8], now: Instant) -> Option<&mut Entry> {
        if self.data.get(key)?.is_expired(now) {
            self.remove(key);
            return None;
        }
        self.data.get_mut(key)
    }

    /// Take `key` out of both the data and the expiry list.
    fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let entry = self.data.remove(key)?;
        if let Some(t) = entry.expires_at {
            self.expiries.remove(&(t, key.to_vec()));
        }
        Some(entry)
    }
}

/// Read a whole number the way Redis does: digits with an optional leading
/// '-', nothing else. "+5", " 5", "05" and "5.0" are all refused.
pub fn parse_int(bytes: &[u8]) -> Option<i64> {
    let n: i64 = std::str::from_utf8(bytes).ok()?.parse().ok()?;
    // Writing the number back out must give exactly the same text.
    (n.to_string().as_bytes() == bytes).then_some(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn set_get_delete() {
        let now = Instant::now();
        let mut s = Store::new();
        assert_eq!(s.get(b"k", now), None);
        s.set(b"k".to_vec(), b"v".to_vec(), None);
        assert_eq!(s.get(b"k", now), Some(b"v".to_vec()));
        assert!(s.exists(b"k", now));
        assert!(s.delete(b"k", now));
        assert!(!s.delete(b"k", now));
        assert!(!s.exists(b"k", now));
    }

    #[test]
    fn key_expires_on_read() {
        let now = Instant::now();
        let mut s = Store::new();
        s.set(b"k".to_vec(), b"v".to_vec(), Some(now + secs(10)));
        assert_eq!(s.get(b"k", now + secs(9)), Some(b"v".to_vec()));
        assert_eq!(s.get(b"k", now + secs(10)), None);
        assert_eq!(s.stored_len(), 0, "read removed the expired key");
        assert!(s.expiries.is_empty());
    }

    #[test]
    fn deleting_expired_key_reports_false() {
        let now = Instant::now();
        let mut s = Store::new();
        s.set(b"k".to_vec(), b"v".to_vec(), Some(now + secs(1)));
        assert!(!s.delete(b"k", now + secs(2)));
    }

    #[test]
    fn plain_set_clears_old_time_limit() {
        let now = Instant::now();
        let mut s = Store::new();
        s.set(b"k".to_vec(), b"a".to_vec(), Some(now + secs(1)));
        s.set(b"k".to_vec(), b"b".to_vec(), None);
        assert_eq!(s.get(b"k", now + secs(5)), Some(b"b".to_vec()));
        assert!(s.expiries.is_empty());
    }

    #[test]
    fn sweep_removes_only_expired_keys() {
        let now = Instant::now();
        let mut s = Store::new();
        s.set(b"a".to_vec(), b"1".to_vec(), Some(now + secs(1)));
        s.set(b"b".to_vec(), b"2".to_vec(), Some(now + secs(5)));
        s.set(b"c".to_vec(), b"3".to_vec(), None);
        assert_eq!(s.sweep(now), 0);
        assert_eq!(s.sweep(now + secs(2)), 1);
        assert_eq!(s.stored_len(), 2);
        assert_eq!(s.sweep(now + secs(9)), 1);
        assert_eq!(s.stored_len(), 1);
        assert!(s.exists(b"c", now + secs(9)));
    }

    #[test]
    fn sweep_stops_at_limit() {
        let now = Instant::now();
        let mut s = Store::new();
        for i in 0..SWEEP_LIMIT + 5 {
            s.set(i.to_string().into_bytes(), b"x".to_vec(), Some(now + secs(1)));
        }
        assert_eq!(s.sweep(now + secs(2)), SWEEP_LIMIT);
        assert_eq!(s.sweep(now + secs(2)), 5);
    }

    #[test]
    fn incr() {
        let now = Instant::now();
        let mut s = Store::new();
        assert_eq!(s.incr_by(b"n", 1, now), Ok(1));
        assert_eq!(s.incr_by(b"n", 1, now), Ok(2));
        s.set(b"n".to_vec(), b"-10".to_vec(), None);
        assert_eq!(s.incr_by(b"n", 1, now), Ok(-9));
        s.set(b"n".to_vec(), b"abc".to_vec(), None);
        assert_eq!(s.incr_by(b"n", 1, now), Err(IncrError::NotAnInteger));
        s.set(b"n".to_vec(), i64::MAX.to_string().into_bytes(), None);
        assert_eq!(s.incr_by(b"n", 1, now), Err(IncrError::Overflow));
    }

    #[test]
    fn incr_keeps_time_limit() {
        let now = Instant::now();
        let mut s = Store::new();
        s.set(b"n".to_vec(), b"5".to_vec(), Some(now + secs(10)));
        assert_eq!(s.incr_by(b"n", 1, now), Ok(6));
        assert_eq!(s.get(b"n", now + secs(11)), None);
    }

    #[test]
    fn incr_on_expired_key_starts_from_zero() {
        let now = Instant::now();
        let mut s = Store::new();
        s.set(b"n".to_vec(), b"5".to_vec(), Some(now + secs(1)));
        assert_eq!(s.incr_by(b"n", 1, now + secs(2)), Ok(1));
        assert_eq!(s.get(b"n", now + secs(100)), Some(b"1".to_vec()), "no time limit now");
    }

    #[test]
    fn strict_integers() {
        assert_eq!(parse_int(b"42"), Some(42));
        assert_eq!(parse_int(b"-7"), Some(-7));
        assert_eq!(parse_int(b"0"), Some(0));
        for bad in [&b"+5"[..], b" 5", b"05", b"5.0", b"", b"-0", b"99999999999999999999"] {
            assert_eq!(parse_int(bad), None, "{:?}", String::from_utf8_lossy(bad));
        }
    }
}
