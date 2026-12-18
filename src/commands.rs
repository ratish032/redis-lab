//! Runs one client command and builds the reply.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::db::{parse_int, IncrError, Store};
use crate::resp::Value;

/// Run one command. `request` is what the client sent, usually an array of
/// bulk strings such as ["ECHO", "hi"].
pub fn execute(request: Value, store: &Mutex<Store>) -> Value {
    let args = match request {
        Value::Array(Some(items)) => items,
        _ => return Value::error("ERR expected a command array"),
    };
    // Every argument must be a bulk string; collect their bytes.
    let mut parts: Vec<Vec<u8>> = Vec::with_capacity(args.len());
    for arg in args {
        match arg {
            Value::Bulk(Some(bytes)) => parts.push(bytes),
            _ => return Value::error("ERR command arguments must be bulk strings"),
        }
    }
    let Some((name, rest)) = parts.split_first() else {
        // An empty line: Redis replies with nothing. An empty array is close enough.
        return Value::Array(Some(vec![]));
    };
    // Command names ignore case: "ping", "PING" and "Ping" are the same.
    let name = String::from_utf8_lossy(name).to_ascii_uppercase();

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
        "GET" | "SET" | "DEL" | "EXISTS" | "INCR" => {
            // One lock per command: other clients wait until it is done, so
            // each command sees and changes the data as one step.
            let mut store = store.lock().unwrap();
            let now = Instant::now();
            match name.as_str() {
                "GET" => get(rest, &mut store, now),
                "SET" => set(rest, &mut store, now),
                "DEL" => del(rest, &mut store, now),
                "EXISTS" => exists(rest, &mut store, now),
                _ => incr(rest, &mut store, now),
            }
        }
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

fn get(args: &[Vec<u8>], store: &mut Store, now: Instant) -> Value {
    match args {
        [key] => Value::Bulk(store.get(key, now)),
        _ => wrong_args("get"),
    }
}

/// SET key value [EX seconds | PX milliseconds] [NX | XX]
fn set(args: &[Vec<u8>], store: &mut Store, now: Instant) -> Value {
    let [key, value, options @ ..] = args else {
        return wrong_args("set");
    };
    let mut expires_at: Option<Instant> = None;
    let mut only_if_missing = false; // NX
    let mut only_if_present = false; // XX

    let mut i = 0;
    while i < options.len() {
        let option = String::from_utf8_lossy(&options[i]).to_ascii_uppercase();
        match option.as_str() {
            "NX" if !only_if_present => only_if_missing = true,
            "XX" if !only_if_missing => only_if_present = true,
            "EX" | "PX" if expires_at.is_none() => {
                let Some(amount) = options.get(i + 1) else {
                    return syntax_error();
                };
                let Some(amount) = parse_int(amount) else {
                    return not_an_integer();
                };
                if amount <= 0 {
                    return Value::error("ERR invalid expire time in 'set' command");
                }
                let amount = amount as u64;
                let length = if option == "EX" {
                    Duration::from_secs(amount)
                } else {
                    Duration::from_millis(amount)
                };
                // A huge number could go past the largest time the clock can hold.
                let Some(t) = now.checked_add(length) else {
                    return Value::error("ERR invalid expire time in 'set' command");
                };
                expires_at = Some(t);
                i += 1; // the number was used too
            }
            // Unknown words, or NX with XX, or EX/PX given twice.
            _ => return syntax_error(),
        }
        i += 1;
    }

    let present = store.exists(key, now);
    if (only_if_missing && present) || (only_if_present && !present) {
        return Value::Bulk(None); // condition not met: nothing stored
    }
    store.set(key.clone(), value.clone(), expires_at);
    Value::Simple("OK".into())
}

fn del(args: &[Vec<u8>], store: &mut Store, now: Instant) -> Value {
    if args.is_empty() {
        return wrong_args("del");
    }
    let removed = args.iter().filter(|key| store.delete(key, now)).count();
    Value::Integer(removed as i64)
}

/// Counts each key named, so `EXISTS a a` gives 2 when `a` exists.
fn exists(args: &[Vec<u8>], store: &mut Store, now: Instant) -> Value {
    if args.is_empty() {
        return wrong_args("exists");
    }
    let found = args.iter().filter(|key| store.exists(key, now)).count();
    Value::Integer(found as i64)
}

fn incr(args: &[Vec<u8>], store: &mut Store, now: Instant) -> Value {
    let [key] = args else {
        return wrong_args("incr");
    };
    match store.incr_by(key, 1, now) {
        Ok(n) => Value::Integer(n),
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
        execute(Value::Array(Some(words.iter().map(|w| Value::bulk(*w)).collect())), store)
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
