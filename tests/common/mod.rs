//! Helpers shared by the end-to-end tests: start the real server binary and
//! talk to it over TCP.

#![allow(dead_code)] // each test file uses only some of these

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// A running server. It is stopped when this value is dropped.
pub struct Server {
    pub child: Child,
    /// Everything the server has printed so far.
    pub output: Arc<Mutex<Vec<String>>>,
}

impl Server {
    /// Start the server with `args` and wait until it is ready.
    pub fn start(args: &[&str]) -> Server {
        let mut child = Command::new(env!("CARGO_BIN_EXE_redis-lab"))
            .args(args)
            .stdout(Stdio::piped())
            .spawn()
            .expect("start server");
        let output = Arc::new(Mutex::new(Vec::new()));
        // Keep reading what the server prints, so it never blocks on a full pipe.
        let stdout = child.stdout.take().unwrap();
        let lines = Arc::clone(&output);
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                lines.lock().unwrap().push(line);
            }
        });
        let server = Server { child, output };
        server.wait_for_output("listening");
        server
    }

    pub fn printed(&self, text: &str) -> bool {
        self.output.lock().unwrap().iter().any(|l| l.contains(text))
    }

    pub fn wait_for_output(&self, text: &str) {
        let output = Arc::clone(&self.output);
        wait_until(&format!("server to print {text:?}"), || output.lock().unwrap().iter().any(|l| l.contains(text)));
    }

    /// Stop it at once, like a crash.
    pub fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
    }
}

/// Check `condition` every 20 ms, for up to 5 seconds.
pub fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A port nobody is using right now.
pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

pub fn connect(port: u16) -> TcpStream {
    let conn = TcpStream::connect(("127.0.0.1", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    conn
}

/// Send one command and return the raw reply. Covers the reply types these
/// tests use: one line, or a "$n" line followed by the value.
pub fn call(conn: &mut TcpStream, words: &[&str]) -> String {
    let mut msg = format!("*{}\r\n", words.len());
    for w in words {
        msg += &format!("${}\r\n{w}\r\n", w.len());
    }
    conn.write_all(msg.as_bytes()).unwrap();
    let mut reply = read_line(conn);
    if let Some(len) = reply.strip_prefix('$').and_then(|n| n.trim_end().parse::<usize>().ok()) {
        let mut value = vec![0u8; len + 2];
        conn.read_exact(&mut value).unwrap();
        reply += &String::from_utf8(value).unwrap();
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
