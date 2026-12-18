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
//! Times are milliseconds since 1 January 1970 (Unix time), so an expiry time
//! still means the same moment after a restart. Every method takes `now` as an
//! argument instead of reading the clock itself. That lets the tests pretend
//! time has passed without waiting.
//!
//! The store also keeps the append-only log (see `aof.rs`): each change is
//! written into `pending`, and `flush_aof` copies it to the file.

use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::io::{self, Write};

use crate::resp::{encode, Value};

struct Entry {
    value: Vec<u8>,
    expires_at: Option<u64>,
}

impl Entry {
    fn is_expired(&self, now: u64) -> bool {
        matches!(self.expires_at, Some(t) if t <= now)
    }
}

#[derive(Default)]
pub struct Store {
    data: HashMap<Vec<u8>, Entry>,
    /// (expiry time, key) for every key that has one, sorted by time.
    expiries: BTreeSet<(u64, Vec<u8>)>,
    /// True while the log file is being replayed at startup. Keys do not
    /// expire then: the log itself says when each expired key was deleted.
    loading: bool,
    /// True when changes should be logged.
    recording: bool,
    /// Logged changes not yet written to the file.
    pending: Vec<u8>,
    aof_file: Option<File>,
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
    pub fn get(&mut self, key: &[u8], now: u64) -> Option<Vec<u8>> {
        self.live_entry(key, now).map(|e| e.value.clone())
    }

    pub fn exists(&mut self, key: &[u8], now: u64) -> bool {
        self.live_entry(key, now).is_some()
    }

    /// Store `value` under `key`, replacing any old value and its time limit.
    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>, expires_at: Option<u64>) {
        self.remove(&key);
        if let Some(t) = expires_at {
            self.expiries.insert((t, key.clone()));
        }
        self.data.insert(key, Entry { value, expires_at });
    }

    /// Delete `key`. Returns true if it existed and had not expired.
    pub fn delete(&mut self, key: &[u8], now: u64) -> bool {
        // Checking first also deletes (and logs) an expired key.
        if !self.exists(key, now) {
            return false;
        }
        self.remove(key);
        true
    }

    /// Add `delta` to the number stored in `key` (a missing key counts as 0).
    /// The key keeps its time limit, as in Redis.
    pub fn incr_by(&mut self, key: &[u8], delta: i64, now: u64) -> Result<i64, IncrError> {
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
    pub fn sweep(&mut self, now: u64) -> usize {
        let mut removed = 0;
        while removed < SWEEP_LIMIT {
            // The first item in the sorted list expires soonest.
            match self.expiries.first() {
                Some((t, _)) if *t <= now => {
                    let (_, key) = self.expiries.pop_first().expect("list is not empty");
                    self.data.remove(&key);
                    self.record(&[b"DEL", &key]);
                    removed += 1;
                }
                _ => break,
            }
        }
        removed
    }

    /// Number of keys stored, including expired ones not yet removed.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.data.len()
    }

    // ----- The append-only log -----

    /// Turn the expiry of keys off (while replaying the log) or back on.
    pub fn set_loading(&mut self, loading: bool) {
        self.loading = loading;
    }

    /// Start logging changes to `file`.
    pub fn enable_aof(&mut self, file: File) {
        self.recording = true;
        self.aof_file = Some(file);
    }

    /// Log one change, as a command that repeats it when replayed.
    pub fn record(&mut self, parts: &[&[u8]]) {
        if !self.recording {
            return;
        }
        let command = Value::Array(Some(parts.iter().map(|p| Value::bulk(*p)).collect()));
        encode(&command, &mut self.pending);
    }

    /// Write logged changes to the file. This hands them to the operating
    /// system; `aof::sync_every_second` makes sure they reach the disk.
    pub fn flush_aof(&mut self) -> io::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        if let Some(file) = &mut self.aof_file {
            file.write_all(&self.pending)?;
        }
        self.pending.clear();
        Ok(())
    }

    /// Log changes without a file, so tests can read what was logged.
    #[cfg(test)]
    pub fn record_without_file(&mut self) {
        self.recording = true;
    }

    #[cfg(test)]
    pub fn pending(&self) -> &[u8] {
        &self.pending
    }

    /// Find `key`, deleting it first if its time is up.
    fn live_entry(&mut self, key: &[u8], now: u64) -> Option<&mut Entry> {
        if self.data.get(key)?.is_expired(now) && !self.loading {
            self.remove(key);
            self.record(&[b"DEL", key]);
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

    const NOW: u64 = 1_700_000_000_000;

    fn secs(n: u64) -> u64 {
        n * 1000
    }

    #[test]
    fn set_get_delete() {
        let mut s = Store::new();
        assert_eq!(s.get(b"k", NOW), None);
        s.set(b"k".to_vec(), b"v".to_vec(), None);
        assert_eq!(s.get(b"k", NOW), Some(b"v".to_vec()));
        assert!(s.exists(b"k", NOW));
        assert!(s.delete(b"k", NOW));
        assert!(!s.delete(b"k", NOW));
        assert!(!s.exists(b"k", NOW));
    }

    #[test]
    fn key_expires_on_read() {
        let mut s = Store::new();
        s.set(b"k".to_vec(), b"v".to_vec(), Some(NOW + secs(10)));
        assert_eq!(s.get(b"k", NOW + secs(9)), Some(b"v".to_vec()));
        assert_eq!(s.get(b"k", NOW + secs(10)), None);
        assert_eq!(s.len(), 0, "read removed the expired key");
        assert!(s.expiries.is_empty());
    }

    #[test]
    fn deleting_expired_key_reports_false() {
        let mut s = Store::new();
        s.set(b"k".to_vec(), b"v".to_vec(), Some(NOW + secs(1)));
        assert!(!s.delete(b"k", NOW + secs(2)));
        assert_eq!(s.len(), 0);
    }

    #[test]
    fn plain_set_clears_old_time_limit() {
        let mut s = Store::new();
        s.set(b"k".to_vec(), b"a".to_vec(), Some(NOW + secs(1)));
        s.set(b"k".to_vec(), b"b".to_vec(), None);
        assert_eq!(s.get(b"k", NOW + secs(5)), Some(b"b".to_vec()));
        assert!(s.expiries.is_empty());
    }

    #[test]
    fn sweep_removes_only_expired_keys() {
        let mut s = Store::new();
        s.set(b"a".to_vec(), b"1".to_vec(), Some(NOW + secs(1)));
        s.set(b"b".to_vec(), b"2".to_vec(), Some(NOW + secs(5)));
        s.set(b"c".to_vec(), b"3".to_vec(), None);
        assert_eq!(s.sweep(NOW), 0);
        assert_eq!(s.sweep(NOW + secs(2)), 1);
        assert_eq!(s.len(), 2);
        assert_eq!(s.sweep(NOW + secs(9)), 1);
        assert_eq!(s.len(), 1);
        assert!(s.exists(b"c", NOW + secs(9)));
    }

    #[test]
    fn sweep_stops_at_limit() {
        let mut s = Store::new();
        for i in 0..SWEEP_LIMIT + 5 {
            s.set(i.to_string().into_bytes(), b"x".to_vec(), Some(NOW + secs(1)));
        }
        assert_eq!(s.sweep(NOW + secs(2)), SWEEP_LIMIT);
        assert_eq!(s.sweep(NOW + secs(2)), 5);
    }

    #[test]
    fn incr() {
        let mut s = Store::new();
        assert_eq!(s.incr_by(b"n", 1, NOW), Ok(1));
        assert_eq!(s.incr_by(b"n", 1, NOW), Ok(2));
        s.set(b"n".to_vec(), b"-10".to_vec(), None);
        assert_eq!(s.incr_by(b"n", 1, NOW), Ok(-9));
        s.set(b"n".to_vec(), b"abc".to_vec(), None);
        assert_eq!(s.incr_by(b"n", 1, NOW), Err(IncrError::NotAnInteger));
        s.set(b"n".to_vec(), i64::MAX.to_string().into_bytes(), None);
        assert_eq!(s.incr_by(b"n", 1, NOW), Err(IncrError::Overflow));
    }

    #[test]
    fn incr_keeps_time_limit() {
        let mut s = Store::new();
        s.set(b"n".to_vec(), b"5".to_vec(), Some(NOW + secs(10)));
        assert_eq!(s.incr_by(b"n", 1, NOW), Ok(6));
        assert_eq!(s.get(b"n", NOW + secs(11)), None);
    }

    #[test]
    fn incr_on_expired_key_starts_from_zero() {
        let mut s = Store::new();
        s.set(b"n".to_vec(), b"5".to_vec(), Some(NOW + secs(1)));
        assert_eq!(s.incr_by(b"n", 1, NOW + secs(2)), Ok(1));
        assert_eq!(s.get(b"n", NOW + secs(100)), Some(b"1".to_vec()), "no time limit now");
    }

    #[test]
    fn nothing_expires_while_loading() {
        let mut s = Store::new();
        s.set_loading(true);
        s.set(b"k".to_vec(), b"v".to_vec(), Some(NOW));
        assert_eq!(s.get(b"k", NOW + secs(5)), Some(b"v".to_vec()));
        s.set_loading(false);
        assert_eq!(s.get(b"k", NOW + secs(5)), None);
    }

    #[test]
    fn expired_keys_are_logged_as_del() {
        let mut s = Store::new();
        s.recording = true;
        s.set(b"a".to_vec(), b"1".to_vec(), Some(NOW));
        s.set(b"b".to_vec(), b"2".to_vec(), Some(NOW));
        assert_eq!(s.get(b"a", NOW), None); // removed on read
        assert_eq!(s.sweep(NOW), 1); // b removed by the sweep
        assert_eq!(s.pending, b"*2\r\n$3\r\nDEL\r\n$1\r\na\r\n*2\r\n$3\r\nDEL\r\n$1\r\nb\r\n");
    }

    #[test]
    fn nothing_logged_unless_recording() {
        let mut s = Store::new();
        s.record(&[b"SET", b"k", b"v"]);
        assert!(s.pending.is_empty());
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
