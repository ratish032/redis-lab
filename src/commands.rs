//! Runs one client command and builds the reply.

use crate::resp::Value;

/// Run one command. `request` is what the client sent, usually an array of
/// bulk strings such as ["ECHO", "hi"].
pub fn execute(request: Value) -> Value {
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

fn wrong_args(cmd: &str) -> Value {
    Value::error(format!("ERR wrong number of arguments for '{cmd}' command"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(words: &[&str]) -> Value {
        execute(Value::Array(Some(words.iter().map(|w| Value::bulk(*w)).collect())))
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
}
