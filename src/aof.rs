//! The append-only file (AOF): how data survives a restart.
//!
//! Every command that changes data is added to the end of the file, in the
//! same RESP form clients send. On startup the server reads the file and runs
//! the commands again, which rebuilds the data.
//!
//! When data reaches the disk:
//! - Logged commands are written to the file before the client gets its reply
//!   (see `handle_client` in main.rs). If the server crashes, nothing is lost.
//! - The operating system may keep written data in memory for a while before
//!   it reaches the disk. Once a second we ask it to finish (`sync_data`), so
//!   a power cut loses at most about one second of writes. Redis calls this
//!   setting "appendfsync everysec", and it is Redis's default too.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use crate::commands::{self, Source};
use crate::db::Store;
use crate::resp::{self, Value};

/// What `load` found in the file.
#[derive(Debug, PartialEq, Eq)]
pub struct LoadReport {
    /// Commands replayed.
    pub commands: usize,
    /// Bytes cut off the end because the last command was incomplete.
    pub truncated_bytes: usize,
}

/// Replay the log at `path` into `store`. A missing file means "no data yet".
///
/// If the server died while writing, the file can end with half a command.
/// Like Redis (with its default "aof-load-truncated yes"), we cut that half
/// command off and start anyway. Anything else that is not valid RESP is an
/// error, and the server refuses to start rather than lose data silently.
pub fn load(path: &Path, store: Store) -> io::Result<(Store, LoadReport)> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Ok((store, LoadReport { commands: 0, truncated_bytes: 0 }));
        }
        Err(e) => return Err(e),
    };

    let store = Mutex::new(store);
    store.lock().unwrap().set_loading(true);
    let mut used = 0;
    let mut count = 0;
    loop {
        match resp::parse(&bytes[used..]) {
            Ok(Some((command, len))) => {
                if let Value::Error(msg) = commands::execute(command, &store, Source::Internal) {
                    // Only commands that worked are logged, so this should not happen.
                    eprintln!("warning: command {} in the AOF failed: {msg}", count + 1);
                }
                used += len;
                count += 1;
            }
            Ok(None) => break,
            Err(resp::ProtocolError(msg)) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{} is damaged at byte {used}: {msg}", path.display()),
                ));
            }
        }
    }
    let mut store = store.into_inner().unwrap();
    store.set_loading(false);
    store.expiry = crate::db::Expiry::default(); // back to normal expiry

    let truncated_bytes = bytes.len() - used;
    if truncated_bytes > 0 {
        OpenOptions::new().write(true).open(path)?.set_len(used as u64)?;
    }
    Ok((store, LoadReport { commands: count, truncated_bytes }))
}

/// Open the log for adding to its end, creating it if needed.
pub fn open(path: &Path) -> io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}

/// Ask the operating system to put the file's data on the disk, once a second,
/// forever. It takes a second handle to the file, so the slow part runs
/// without holding the store's lock. (The handle is fetched each time because
/// a rewrite replaces the file.)
pub async fn sync_every_second(store: std::sync::Arc<Mutex<Store>>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tick.tick().await;
        let Some(file) = store.lock().unwrap().aof_handle() else { continue };
        // sync_data can take a while, so it runs on a thread meant for slow,
        // blocking work, not on the threads serving clients.
        let result = tokio::task::spawn_blocking(move || file.sync_data()).await;
        if let Ok(Err(e)) = result {
            eprintln!("warning: AOF sync failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fresh, empty folder for one test's files.
    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("redis-lab-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn command(words: &[&str]) -> Vec<u8> {
        let mut out = Vec::new();
        resp::encode(&Value::Array(Some(words.iter().map(|w| Value::bulk(*w)).collect())), &mut out);
        out
    }

    #[test]
    fn missing_file_is_empty_store() {
        let dir = temp_dir("missing");
        let (store, report) = load(&dir.join("none.aof"), Store::new()).unwrap();
        assert_eq!(store.len(), 0);
        assert_eq!(report, LoadReport { commands: 0, truncated_bytes: 0 });
    }

    #[test]
    fn replays_commands() {
        let dir = temp_dir("replay");
        let path = dir.join("a.aof");
        let mut log = command(&["SET", "a", "1"]);
        log.extend(command(&["INCR", "a"]));
        log.extend(command(&["SET", "b", "x"]));
        log.extend(command(&["DEL", "b"]));
        std::fs::write(&path, &log).unwrap();

        let (mut store, report) = load(&path, Store::new()).unwrap();
        assert_eq!(report.commands, 4);
        let now = commands::now_ms();
        assert_eq!(store.get(b"a", now), Some(b"2".to_vec()));
        assert_eq!(store.get(b"b", now), None);
    }

    #[test]
    fn expired_key_still_counts_while_replaying() {
        // The key had expired by the time of the restart, but the INCR ran
        // while it was still alive, so replay must add to 5, not start at 0.
        let dir = temp_dir("expired");
        let path = dir.join("a.aof");
        let mut log = command(&["SET", "n", "5", "PXAT", "1000"]);
        log.extend(command(&["INCR", "n"]));
        log.extend(command(&["SET", "copy", "x"]));
        std::fs::write(&path, &log).unwrap();

        let (mut store, _) = load(&path, Store::new()).unwrap();
        assert_eq!(store.len(), 2, "n is still stored after replay");
        assert_eq!(store.get(b"n", commands::now_ms()), None, "but it is expired now");
    }

    #[test]
    fn cuts_off_half_written_command() {
        let dir = temp_dir("truncated");
        let path = dir.join("a.aof");
        let good = command(&["SET", "a", "1"]);
        let mut log = good.clone();
        log.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$1\r\nb"); // crash mid-write
        std::fs::write(&path, &log).unwrap();

        let (mut store, report) = load(&path, Store::new()).unwrap();
        assert_eq!(report.commands, 1);
        assert_eq!(report.truncated_bytes, log.len() - good.len());
        assert_eq!(std::fs::read(&path).unwrap(), good, "file was cut back");
        assert_eq!(store.get(b"a", commands::now_ms()), Some(b"1".to_vec()));
    }

    #[test]
    fn refuses_damaged_file() {
        let dir = temp_dir("damaged");
        let path = dir.join("a.aof");
        let mut log = command(&["SET", "a", "1"]);
        log.extend_from_slice(b"*1\r\n?garbage\r\n");
        std::fs::write(&path, &log).unwrap();
        let err = load(&path, Store::new()).err().expect("should fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn rewrite_shrinks_the_file() {
        let dir = temp_dir("rewrite");
        let path = dir.join("a.aof");
        let store = Mutex::new(Store::new());
        store.lock().unwrap().enable_aof(open(&path).unwrap(), path.clone());
        let run = |words: &[&str]| {
            let request = Value::Array(Some(words.iter().map(|w| Value::bulk(*w)).collect()));
            commands::execute(request, &store, Source::Client)
        };
        for _ in 0..100 {
            run(&["INCR", "n"]);
        }
        run(&["SET", "t", "x", "PXAT", "99999999999999"]);
        run(&["SET", "gone", "x"]);
        run(&["DEL", "gone"]);
        store.lock().unwrap().flush_log().unwrap();
        let before = std::fs::metadata(&path).unwrap().len();

        assert_eq!(run(&["BGREWRITEAOF"]), Value::Simple("AOF rewritten".into()));
        run(&["INCR", "n"]); // goes into the new file
        store.lock().unwrap().flush_log().unwrap();
        assert!(std::fs::metadata(&path).unwrap().len() < before / 10);

        let (mut copy, report) = load(&path, Store::new()).unwrap();
        assert_eq!(report.commands, 3);
        let now = commands::now_ms();
        assert_eq!(copy.get(b"n", now), Some(b"101".to_vec()));
        assert_eq!(copy.get(b"t", now), Some(b"x".to_vec()));
        assert_eq!(copy.get(b"gone", now), None);
    }

    #[test]
    fn logged_changes_reach_the_file() {
        let dir = temp_dir("write");
        let path = dir.join("a.aof");
        let store = Mutex::new(Store::new());
        store.lock().unwrap().enable_aof(open(&path).unwrap(), path.clone());
        let run = |words: &[&str]| {
            let request = Value::Array(Some(words.iter().map(|w| Value::bulk(*w)).collect()));
            commands::execute(request, &store, Source::Client)
        };
        run(&["SET", "k", "v"]);
        run(&["INCR", "n"]);
        store.lock().unwrap().flush_log().unwrap();

        let (mut copy, report) = load(&path, Store::new()).unwrap();
        assert_eq!(report.commands, 2);
        assert_eq!(copy.get(b"k", commands::now_ms()), Some(b"v".to_vec()));
        assert_eq!(copy.get(b"n", commands::now_ms()), Some(b"1".to_vec()));
    }
}
