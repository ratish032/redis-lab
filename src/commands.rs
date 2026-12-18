//! Runs one client command and builds the reply.

use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::db::{parse_int, Expiry, IncrError, Store};
use crate::resp::Value;

/// Who sent a command.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Source {
    /// A normal client.
    Client,
    /// The server itself: replaying the AOF, or a replica running a change
    /// its master sent. These may write even on a replica, and see keys
    /// whose time is up as still there (see `Expiry::Ignore`).
    Internal,
}

/// Commands that change data. A replica refuses them from clients.
const WRITE_COMMANDS: &[&str] = &["SET", "DEL", "UNLINK", "INCR"];

/// Run one command. `request` is what the client sent, usually an array of
/// bulk strings such as ["ECHO", "hi"].
pub fn execute(request: Value, store: &Mutex<Store>, source: Source) -> Value {
    // One lock per command: other clients wait until it is done, so each
    // command sees and changes the data as one step.
    execute_on(request, &mut store.lock().unwrap(), source)
}

/// Turn a request into its words, or an error reply if it is not an array of
/// bulk strings.
pub fn words(request: Value) -> Result<Vec<Vec<u8>>, Value> {
    let Value::Array(Some(items)) = request else {
        return Err(Value::error("ERR expected a command array"));
    };
    items
        .into_iter()
        .map(|item| match item {
            Value::Bulk(Some(bytes)) => Ok(bytes),
            _ => Err(Value::error("ERR command arguments must be bulk strings")),
        })
        .collect()
}

/// Like `execute`, for a caller that already holds the lock.
pub fn execute_on(request: Value, store: &mut Store, source: Source) -> Value {
    let parts = match words(request) {
        Ok(parts) => parts,
        Err(reply) => return reply,
    };
    let Some((name, rest)) = parts.split_first() else {
        // An empty line: Redis replies with nothing. An empty array is close enough.
        return Value::Array(Some(vec![]));
    };
    // Command names ignore case: "ping", "PING" and "Ping" are the same.
    let name = String::from_utf8_lossy(name).to_ascii_uppercase();

    let is_replica = store.repl.is_replica();
    if source == Source::Client && is_replica && WRITE_COMMANDS.contains(&name.as_str()) {
        return Value::error("READONLY You can't write against a read only replica.");
    }
    store.expiry = match source {
        Source::Internal => Expiry::Ignore,
        Source::Client if is_replica => Expiry::Hide,
        Source::Client => Expiry::Delete,
    };
    let now = now_ms();

    match name.as_str() {
        "PING" => match rest {
            [] => Value::Simple("PONG".into()),
            [msg] => Value::bulk(msg.clone()),
            _ => wrong_args("ping"),
        },
        "ECHO" => match rest {
            [msg] => Value::bulk(msg.clone()),
            _ => wrong_args("echo"),
        },
        // redis-cli asks for command docs when it starts. An empty list means
        // "no docs", and the client carries on normally.
        "COMMAND" => Value::Array(Some(vec![])),
        "GET" => get(rest, store, now),
        "SET" => set(rest, store, now),
        "DEL" | "UNLINK" => del(rest, store, now),
        "EXISTS" => exists(rest, store, now),
        "INCR" => incr(rest, store, now),
        "DBSIZE" => Value::Integer(store.len() as i64),
        // Only database 0 exists. Masters (Redis ones too) send SELECT 0.
        "SELECT" => match rest {
            [db] if db.as_slice() == b"0" => Value::Simple("OK".into()),
            [_] => Value::error("ERR DB index is out of range"),
            _ => wrong_args("select"),
        },
        "INFO" => {
            let section = rest.first().map(|s| String::from_utf8_lossy(s).to_ascii_lowercase());
            match section.as_deref() {
                None | Some("replication") | Some("all") | Some("everything") => {
                    Value::bulk(store.repl.info())
                }
                Some(_) => Value::bulk(""),
            }
        }
        "BGREWRITEAOF" => match store.rewrite_aof(now) {
            // Unlike Redis, this runs right away rather than in the background.
            Ok(()) => Value::Simple("AOF rewritten".into()),
            Err(e) => Value::error(format!("ERR AOF rewrite failed: {e}")),
        },
        _ => {
            let shown: Vec<String> = rest
                .iter()
                .take(5)
                .map(|a| format!("'{}'", String::from_utf8_lossy(a)))
                .collect();
            Value::error(format!(
                "ERR unknown command '{}', with args beginning with: {}",
                name.to_ascii_lowercase(),
                shown.join(" ")
            ))
        }
    }
}

fn get(args: &[Vec<u8>], store: &mut Store, now: u64) -> Value {
    match args {
        [key] => Value::Bulk(store.get(key, now)),
        _ => wrong_args("get"),
    }
}

/// The time now, in milliseconds since 1 January 1970.
pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// SET key value [EX seconds | PX milliseconds | EXAT unix-seconds | PXAT unix-ms] [NX | XX]
fn set(args: &[Vec<u8>], store: &mut Store, now: u64) -> Value {
    let [key, value, options @ ..] = args else {
        return wrong_args("set");
    };
    let mut expires_at: Option<u64> = None;
    let mut only_if_missing = false; // NX
    let mut only_if_present = false; // XX

    let mut i = 0;
    while i < options.len() {
        let option = String::from_utf8_lossy(&options[i]).to_ascii_uppercase();
        match option.as_str() {
            "NX" if !only_if_present => only_if_missing = true,
            "XX" if !only_if_missing => only_if_present = true,
            "EX" | "PX" | "EXAT" | "PXAT" if expires_at.is_none() => {
                let Some(amount) = options.get(i + 1) else {
                    return syntax_error();
                };
                let Some(amount) = parse_int(amount) else {
                    return not_an_integer();
                };
                if amount <= 0 {
                    return Value::error("ERR invalid expire time in 'set' command");
                }
                // Turn every form into "milliseconds since 1970". `checked_`
                // gives None instead of a wrong answer when the number is too big.
                let amount = amount as u64;
                let at = match option.as_str() {
                    "EX" => amount.checked_mul(1000).and_then(|ms| now.checked_add(ms)),
                    "PX" => now.checked_add(amount),
                    "EXAT" => amount.checked_mul(1000),
                    _ => Some(amount), // PXAT
                };
                let Some(at) = at.filter(|t| *t <= i64::MAX as u64) else {
                    return Value::error("ERR invalid expire time in 'set' command");
                };
                expires_at = Some(at);
                i += 1; // the number was used too
            }
            // Unknown words, or NX with XX, or two expiry options.
            _ => return syntax_error(),
        }
        i += 1;
    }

    let present = store.exists(key, now);
    if (only_if_missing && present) || (only_if_present && !present) {
        return Value::Bulk(None); // condition not met: nothing stored
    }
    store.set(key.clone(), value.clone(), expires_at);
    // Log the expiry as a fixed moment (PXAT), not "N seconds from now",
    // so replaying the log later gives the same expiry time.
    match expires_at {
        Some(at) => store.record(&[b"SET", key, value, b"PXAT", at.to_string().as_bytes()]),
        None => store.record(&[b"SET", key, value]),
    }
    Value::Simple("OK".into())
}

fn del(args: &[Vec<u8>], store: &mut Store, now: u64) -> Value {
    if args.is_empty() {
        return wrong_args("del");
    }
    let mut removed: Vec<&[u8]> = vec![b"DEL"];
    for key in args {
        if store.delete(key, now) {
            removed.push(key);
        }
    }
    if removed.len() > 1 {
        store.record(&removed);
    }
    Value::Integer(removed.len() as i64 - 1)
}

/// Counts each key named, so `EXISTS a a` gives 2 when `a` exists.
fn exists(args: &[Vec<u8>], store: &mut Store, now: u64) -> Value {
    if args.is_empty() {
        return wrong_args("exists");
    }
    let found = args.iter().filter(|key| store.exists(key, now)).count();
    Value::Integer(found as i64)
}

fn incr(args: &[Vec<u8>], store: &mut Store, now: u64) -> Value {
    let [key] = args else {
        return wrong_args("incr");
    };
    match store.incr_by(key, 1, now) {
        Ok(n) => {
            store.record(&[b"INCR", key]);
            Value::Integer(n)
        }
        Err(IncrError::NotAnInteger) => not_an_integer(),
        Err(IncrError::Overflow) => Value::error("ERR increment or decrement would overflow"),
    }
}

fn syntax_error() -> Value {
    Value::error("ERR syntax error")
}

fn not_an_integer() -> Value {
    Value::error("ERR value is not an integer or out of range")
}

fn wrong_args(cmd: &str) -> Value {
    Value::error(format!("ERR wrong number of arguments for '{cmd}' command"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn run(store: &Mutex<Store>, words: &[&str]) -> Value {
        execute(Value::Array(Some(words.iter().map(|w| Value::bulk(*w)).collect())), store, Source::Client)
    }

    fn cmd(words: &[&str]) -> Value {
        run(&Mutex::new(Store::new()), words)
    }

    fn ok() -> Value {
        Value::Simple("OK".into())
    }

    fn int(n: i64) -> Value {
        Value::Integer(n)
    }

    #[test]
    fn ping() {
        assert_eq!(cmd(&["PING"]), Value::Simple("PONG".into()));
        assert_eq!(cmd(&["ping", "hey"]), Value::bulk("hey"));
        assert!(matches!(cmd(&["PING", "a", "b"]), Value::Error(_)));
    }

    #[test]
    fn echo() {
        assert_eq!(cmd(&["EcHo", "hello world"]), Value::bulk("hello world"));
        assert!(matches!(cmd(&["ECHO"]), Value::Error(_)));
    }

    #[test]
    fn unknown_command() {
        assert_eq!(
            cmd(&["FLY", "x"]),
            Value::error("ERR unknown command 'fly', with args beginning with: 'x'")
        );
    }

    #[test]
    fn get_set() {
        let s = Mutex::new(Store::new());
        assert_eq!(run(&s, &["GET", "k"]), Value::Bulk(None));
        assert_eq!(run(&s, &["SET", "k", "v"]), ok());
        assert_eq!(run(&s, &["get", "k"]), Value::bulk("v"));
        assert!(matches!(run(&s, &["GET"]), Value::Error(_)));
        assert!(matches!(run(&s, &["SET", "k"]), Value::Error(_)));
    }

    #[test]
    fn set_nx_xx() {
        let s = Mutex::new(Store::new());
        assert_eq!(run(&s, &["SET", "k", "1", "XX"]), Value::Bulk(None));
        assert_eq!(run(&s, &["GET", "k"]), Value::Bulk(None));
        assert_eq!(run(&s, &["SET", "k", "1", "nx"]), ok());
        assert_eq!(run(&s, &["SET", "k", "2", "NX"]), Value::Bulk(None));
        assert_eq!(run(&s, &["GET", "k"]), Value::bulk("1"));
        assert_eq!(run(&s, &["SET", "k", "3", "XX"]), ok());
        assert_eq!(run(&s, &["GET", "k"]), Value::bulk("3"));
    }

    #[test]
    fn set_expiry_options() {
        let s = Mutex::new(Store::new());
        assert_eq!(run(&s, &["SET", "a", "v", "EX", "100"]), ok());
        assert_eq!(run(&s, &["SET", "b", "v", "px", "100000", "NX"]), ok());
        assert_eq!(run(&s, &["GET", "b"]), Value::bulk("v"));
        // A 1 ms limit is gone after a short wait.
        assert_eq!(run(&s, &["SET", "c", "v", "PX", "1"]), ok());
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(run(&s, &["GET", "c"]), Value::Bulk(None));
    }

    #[test]
    fn set_bad_options() {
        let syntax = Value::error("ERR syntax error");
        let invalid = Value::error("ERR invalid expire time in 'set' command");
        assert_eq!(cmd(&["SET", "k", "v", "NX", "XX"]), syntax);
        assert_eq!(cmd(&["SET", "k", "v", "EX", "1", "PX", "1"]), syntax);
        assert_eq!(cmd(&["SET", "k", "v", "EX"]), syntax);
        assert_eq!(cmd(&["SET", "k", "v", "FOO"]), syntax);
        assert_eq!(cmd(&["SET", "k", "v", "EX", "0"]), invalid);
        assert_eq!(cmd(&["SET", "k", "v", "PX", "-5"]), invalid);
        assert_eq!(cmd(&["SET", "k", "v", "EX", i64::MAX.to_string().as_str()]), invalid);
        assert_eq!(
            cmd(&["SET", "k", "v", "EX", "ten"]),
            Value::error("ERR value is not an integer or out of range")
        );
    }

    #[test]
    fn set_absolute_expiry() {
        let s = Mutex::new(Store::new());
        let future = (now_ms() / 1000 + 100).to_string();
        assert_eq!(run(&s, &["SET", "a", "v", "EXAT", &future]), ok());
        assert_eq!(run(&s, &["GET", "a"]), Value::bulk("v"));
        // A moment already in the past is allowed; the key is just gone.
        assert_eq!(run(&s, &["SET", "b", "v", "PXAT", "1"]), ok());
        assert_eq!(run(&s, &["GET", "b"]), Value::Bulk(None));
    }

    #[test]
    fn changes_are_logged() {
        let s = Mutex::new(Store::new());
        run(&s, &["SET", "a", "1"]);
        run(&s, &["SET", "t", "x", "PXAT", "99999999999999"]);
        run(&s, &["SET", "a", "2", "NX"]); // not done, so not logged
        run(&s, &["GET", "a"]);
        run(&s, &["INCR", "a"]);
        run(&s, &["INCR", "t"]); // fails, so not logged
        run(&s, &["DEL", "a", "missing"]);
        run(&s, &["DEL", "missing"]);
        let mut expected = Vec::new();
        for cmd in [
            &["SET", "a", "1"][..],
            &["SET", "t", "x", "PXAT", "99999999999999"],
            &["INCR", "a"],
            &["DEL", "a"],
        ] {
            crate::resp::encode(&Value::Array(Some(cmd.iter().map(|w| Value::bulk(*w)).collect())), &mut expected);
        }
        assert_eq!(s.lock().unwrap().pending(), &expected[..]);
    }

    #[test]
    fn replica_refuses_client_writes() {
        let s = Mutex::new(Store::new());
        s.lock().unwrap().repl.role = crate::replication::Role::Replica(crate::replication::ReplicaState::for_test());
        let readonly = Value::error("READONLY You can't write against a read only replica.");
        assert_eq!(run(&s, &["SET", "k", "v"]), readonly);
        assert_eq!(run(&s, &["INCR", "n"]), readonly);
        assert_eq!(run(&s, &["DEL", "k"]), readonly);
        assert_eq!(run(&s, &["GET", "k"]), Value::Bulk(None), "reads still work");
        // The same command from the master goes through.
        let set = Value::Array(Some(["SET", "k", "v"].iter().map(|w| Value::bulk(*w)).collect()));
        assert_eq!(execute(set, &s, Source::Internal), ok());
        assert_eq!(run(&s, &["GET", "k"]), Value::bulk("v"));
    }

    #[test]
    fn replica_hides_expired_keys_without_deleting() {
        let s = Mutex::new(Store::new());
        run(&s, &["SET", "k", "v", "PXAT", "1"]);
        s.lock().unwrap().repl.role = crate::replication::Role::Replica(crate::replication::ReplicaState::for_test());
        assert_eq!(run(&s, &["GET", "k"]), Value::Bulk(None));
        assert_eq!(run(&s, &["DBSIZE"]), int(1), "still stored until the master sends DEL");
    }

    #[test]
    fn small_commands() {
        let s = Mutex::new(Store::new());
        run(&s, &["SET", "a", "1"]);
        assert_eq!(run(&s, &["DBSIZE"]), int(1));
        assert_eq!(run(&s, &["UNLINK", "a"]), int(1));
        assert_eq!(run(&s, &["SELECT", "0"]), ok());
        assert_eq!(run(&s, &["SELECT", "1"]), Value::error("ERR DB index is out of range"));
        let Value::Bulk(Some(info)) = run(&s, &["INFO", "replication"]) else { panic!() };
        assert!(String::from_utf8(info).unwrap().contains("role:master"));
    }

    #[test]
    fn del_exists() {
        let s = Mutex::new(Store::new());
        run(&s, &["SET", "a", "1"]);
        run(&s, &["SET", "b", "2"]);
        assert_eq!(run(&s, &["EXISTS", "a", "a", "b", "zz"]), int(3));
        assert_eq!(run(&s, &["DEL", "a", "zz"]), int(1));
        assert_eq!(run(&s, &["EXISTS", "a"]), int(0));
        assert!(matches!(run(&s, &["DEL"]), Value::Error(_)));
    }

    #[test]
    fn incr_command() {
        let s = Mutex::new(Store::new());
        assert_eq!(run(&s, &["INCR", "n"]), int(1));
        assert_eq!(run(&s, &["INCR", "n"]), int(2));
        assert_eq!(run(&s, &["GET", "n"]), Value::bulk("2"));
        run(&s, &["SET", "n", "x"]);
        assert_eq!(run(&s, &["INCR", "n"]), Value::error("ERR value is not an integer or out of range"));
        run(&s, &["SET", "n", "9223372036854775807"]);
        assert_eq!(run(&s, &["INCR", "n"]), Value::error("ERR increment or decrement would overflow"));
    }
}
