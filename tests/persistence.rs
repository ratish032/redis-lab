//! End-to-end test: run the real server, kill it without warning, start it
//! again, and check the data came back from the append-only file.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

/// Start the server binary on `port`, logging to `aof`, and wait until it
/// is ready. Returns the running process and the lines it printed at startup.
fn start(port: u16, aof: &Path) -> (Child, Vec<String>) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_redis-lab"))
        .args(["--port", &port.to_string(), "--aof"])
        .arg(aof)
        .stdout(Stdio::piped())
        .spawn()
        .expect("start server");
    let mut lines = Vec::new();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    loop {
        let mut line = String::new();
        if out.read_line(&mut line).unwrap() == 0 {
            panic!("server exited early: {lines:?}");
        }
        let ready = line.contains("listening");
        lines.push(line.trim().to_string());
        if ready {
            return (child, lines);
        }
    }
}

/// Send one command and return the raw reply. Covers the reply types these
/// commands give: one line, or a "$n" line followed by the value.
fn call(conn: &mut TcpStream, words: &[&str]) -> String {
    let mut msg = format!("*{}\r\n", words.len());
    for w in words {
        msg += &format!("${}\r\n{w}\r\n", w.len());
    }
    conn.write_all(msg.as_bytes()).unwrap();
    let mut reply = read_line(conn);
    if reply.starts_with('$') && reply != "$-1\r\n" {
        reply += &read_line(conn);
    }
    reply
}

/// Read up to and including the next "\r\n", one byte at a time.
fn read_line(conn: &mut TcpStream) -> String {
    let mut line = Vec::new();
    let mut byte = [0u8; 1];
    while !line.ends_with(b"\r\n") {
        conn.read_exact(&mut byte).unwrap();
        line.push(byte[0]);
    }
    String::from_utf8(line).unwrap()
}

fn connect(port: u16) -> TcpStream {
    let conn = TcpStream::connect(("127.0.0.1", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    conn
}

#[test]
fn data_survives_a_crash() {
    let dir = std::env::temp_dir().join(format!("redis-lab-it-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let aof = dir.join("test.aof");
    let port = 16380 + (std::process::id() % 1000) as u16;

    let (mut server, _) = start(port, &aof);
    let mut c = connect(port);
    assert_eq!(call(&mut c, &["SET", "name", "lab"]), "+OK\r\n");
    assert_eq!(call(&mut c, &["INCR", "hits"]), ":1\r\n");
    assert_eq!(call(&mut c, &["INCR", "hits"]), ":2\r\n");
    assert_eq!(call(&mut c, &["SET", "gone", "x"]), "+OK\r\n");
    assert_eq!(call(&mut c, &["DEL", "gone"]), ":1\r\n");
    assert_eq!(call(&mut c, &["SET", "later", "y", "EX", "1000"]), "+OK\r\n");
    assert_eq!(call(&mut c, &["SET", "brief", "z", "PX", "100"]), "+OK\r\n");
    // Like a crash: no chance to save anything on the way out.
    server.kill().unwrap();
    server.wait().unwrap();

    std::thread::sleep(Duration::from_millis(150)); // let "brief" expire
    let (mut server, lines) = start(port, &aof);
    assert!(lines.iter().any(|l| l.starts_with("loaded 7 commands")), "{lines:?}");
    let mut c = connect(port);
    assert_eq!(call(&mut c, &["GET", "name"]), "$3\r\nlab\r\n");
    assert_eq!(call(&mut c, &["GET", "hits"]), "$1\r\n2\r\n");
    assert_eq!(call(&mut c, &["EXISTS", "gone"]), ":0\r\n");
    assert_eq!(call(&mut c, &["GET", "later"]), "$1\r\ny\r\n");
    assert_eq!(call(&mut c, &["GET", "brief"]), "$-1\r\n");
    server.kill().unwrap();
    server.wait().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
