//! redis-lab: a small server that speaks the Redis protocol (RESP2).
//!
//! Start it with `cargo run --release`. Options:
//!   --port N                listen on port N (default 6380)
//!   --aof PATH              where to keep the append-only log (default appendonly.aof)
//!   --no-aof                keep data in memory only; nothing survives a restart
//!   --replicaof HOST PORT   start as a replica of another server

mod aof;
mod commands;
mod db;
mod rdb;
mod replication;
mod resp;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use commands::Source;
use db::Store;
use resp::Value;

const DEFAULT_PORT: u16 = 6380;
const DEFAULT_AOF: &str = "appendonly.aof";

// One thread runs every client, like Redis. All commands need the one lock on
// the store anyway, so more threads mostly wait for each other: benchmarks
// showed 25-40% fewer requests per second with tokio's default of one thread
// per CPU core (see README). Slow file syncs still run on a separate thread.
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let port = arg_value("--port", 1).and_then(|p| p.parse().ok()).unwrap_or(DEFAULT_PORT);
    let aof_path: Option<PathBuf> = if has_flag("--no-aof") {
        None
    } else {
        Some(arg_value("--aof", 1).unwrap_or_else(|| DEFAULT_AOF.into()).into())
    };

    let mut store = Store::new();
    if let Some(path) = &aof_path {
        let (loaded, report) = match aof::load(path, store) {
            Ok(result) => result,
            Err(e) => {
                eprintln!("error: could not load the AOF: {e}");
                std::process::exit(1);
            }
        };
        store = loaded;
        println!("loaded {} commands from {}", report.commands, path.display());
        if report.truncated_bytes > 0 {
            println!(
                "warning: the AOF ended with an incomplete command; removed its last {} bytes",
                report.truncated_bytes
            );
        }
        store.enable_aof(aof::open(path)?, path.clone());
    }

    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    println!("redis-lab listening on 127.0.0.1:{port}");

    // One store shared by every client. `Arc` lets many tasks hold it;
    // `Mutex` lets only one of them change it at a time.
    let store = Arc::new(Mutex::new(store));

    if aof_path.is_some() {
        tokio::spawn(aof::sync_every_second(Arc::clone(&store)));
    }
    if let (Some(host), Some(master_port)) = (arg_value("--replicaof", 1), arg_value("--replicaof", 2)) {
        let args = [host.into_bytes(), master_port.into_bytes()];
        if let Value::Error(e) = replication::replicaof(&store, &args, port) {
            eprintln!("error: --replicaof: {e}");
            std::process::exit(1);
        }
    }

    // Background task: remove expired keys every 100 ms, and ping replicas
    // every 10 seconds.
    let timer_store = Arc::clone(&store);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        let mut ticks: u64 = 0;
        loop {
            tick.tick().await;
            ticks += 1;
            let mut store = timer_store.lock().unwrap();
            store.sweep(commands::now_ms());
            // The sweep logs a DEL for each key it removed.
            if let Err(e) = store.flush_log() {
                eprintln!("warning: could not write the AOF: {e}");
            }
            if ticks % 100 == 0 {
                store.repl.ping_replicas();
            }
        }
    });

    loop {
        let (socket, addr) = listener.accept().await?;
        // Each client gets its own task, so one slow client never blocks the others.
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, store, port).await {
                eprintln!("client {addr}: {e}");
            }
        });
    }
}

/// The word `n` places after `name` on the command line, e.g. for
/// `--port 7000`, `arg_value("--port", 1)` gives "7000".
fn arg_value(name: &str, n: usize) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    let i = args.iter().position(|a| a == name)?;
    args.get(i + n).cloned()
}

fn has_flag(name: &str) -> bool {
    std::env::args().any(|a| a == name)
}

/// Serve one client until it disconnects.
async fn handle_client(mut socket: TcpStream, store: Arc<Mutex<Store>>, my_port: u16) -> std::io::Result<()> {
    let mut input: Vec<u8> = Vec::with_capacity(4096);
    let mut output: Vec<u8> = Vec::with_capacity(4096);
    let mut chunk = [0u8; 16 * 1024];
    // Set by a replica during its handshake (REPLCONF listening-port).
    let mut listening_port: Option<u16> = None;

    loop {
        let n = socket.read(&mut chunk).await?;
        if n == 0 {
            return Ok(()); // the client closed the connection
        }
        input.extend_from_slice(&chunk[..n]);

        // The buffer may hold several commands (clients can send many at once,
        // called pipelining) and the start of one more. Run every complete one.
        let mut used = 0;
        loop {
            let request = match resp::parse(&input[used..]) {
                Ok(Some((request, len))) => {
                    used += len;
                    request
                }
                Ok(None) => break, // wait for more bytes
                Err(resp::ProtocolError(msg)) => {
                    // Like Redis: send the error, then hang up.
                    resp::encode(&Value::error(format!("ERR Protocol error: {msg}")), &mut output);
                    socket.write_all(&output).await?;
                    return Ok(());
                }
            };
            let words = match commands::words(request) {
                Ok(words) => words,
                Err(reply) => {
                    resp::encode(&reply, &mut output);
                    continue;
                }
            };
            let name = words.first().map(|w| String::from_utf8_lossy(w).to_ascii_uppercase());
            // A few commands are about this connection or the server's role,
            // so they are handled here rather than in `commands`.
            let reply = match name.as_deref() {
                Some("REPLCONF") => replication::replconf(&words[1..], &mut listening_port),
                Some("REPLICAOF") | Some("SLAVEOF") => Some(replication::replicaof(&store, &words[1..], my_port)),
                Some("PSYNC") => {
                    // From now on this connection carries the replication
                    // stream. Send any earlier replies first.
                    socket.write_all(&output).await?;
                    return replication::serve_replica(socket, store, &words[1..], listening_port).await;
                }
                _ => {
                    let request = Value::Array(Some(words.into_iter().map(Value::bulk).collect()));
                    Some(commands::execute(request, &store, Source::Client))
                }
            };
            if let Some(reply) = reply {
                resp::encode(&reply, &mut output);
            }
        }
        input.drain(..used); // drop the commands we have handled

        // Write the changes to the log (and send them to replicas) before
        // replying, so a client is never told "OK" about a change the log
        // does not have.
        store.lock().unwrap().flush_log()?;

        if !output.is_empty() {
            socket.write_all(&output).await?;
            output.clear();
        }
    }
}
