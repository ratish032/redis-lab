//! redis-lab: a small server that speaks the Redis protocol (RESP2).
//!
//! Start it with `cargo run --release`. Options:
//!   --port N       listen on port N (default 6380)
//!   --aof PATH     where to keep the append-only log (default appendonly.aof)
//!   --no-aof       keep data in memory only; nothing survives a restart

mod aof;
mod commands;
mod db;
mod resp;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use db::Store;

const DEFAULT_PORT: u16 = 6380;
const DEFAULT_AOF: &str = "appendonly.aof";

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let port = arg_value("--port").and_then(|p| p.parse().ok()).unwrap_or(DEFAULT_PORT);
    let aof_path: Option<PathBuf> = if has_flag("--no-aof") {
        None
    } else {
        Some(arg_value("--aof").unwrap_or_else(|| DEFAULT_AOF.into()).into())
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
        let file = aof::open(path)?;
        tokio::spawn(aof::sync_every_second(file.try_clone()?));
        store.enable_aof(file);
    }

    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    println!("redis-lab listening on 127.0.0.1:{port}");

    // One store shared by every client. `Arc` lets many tasks hold it;
    // `Mutex` lets only one of them change it at a time.
    let store = Arc::new(Mutex::new(store));

    // Background task: remove expired keys every 100 ms.
    let sweeper_store = Arc::clone(&store);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tick.tick().await;
            let mut store = sweeper_store.lock().unwrap();
            store.sweep(commands::now_ms());
            // The sweep logs a DEL for each key it removed.
            if let Err(e) = store.flush_aof() {
                eprintln!("warning: could not write the AOF: {e}");
            }
        }
    });

    loop {
        let (socket, addr) = listener.accept().await?;
        // Each client gets its own task, so one slow client never blocks the others.
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, &store).await {
                eprintln!("client {addr}: {e}");
            }
        });
    }
}

/// The word after `name` on the command line, e.g. `--port 7000` gives "7000".
fn arg_value(name: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    let i = args.iter().position(|a| a == name)?;
    args.get(i + 1).cloned()
}

fn has_flag(name: &str) -> bool {
    std::env::args().any(|a| a == name)
}

/// Serve one client until it disconnects.
async fn handle_client(mut socket: TcpStream, store: &Mutex<Store>) -> std::io::Result<()> {
    let mut input: Vec<u8> = Vec::with_capacity(4096);
    let mut output: Vec<u8> = Vec::with_capacity(4096);
    let mut chunk = [0u8; 16 * 1024];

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
            match resp::parse(&input[used..]) {
                Ok(Some((request, len))) => {
                    used += len;
                    resp::encode(&commands::execute(request, store), &mut output);
                }
                Ok(None) => break, // wait for more bytes
                Err(resp::ProtocolError(msg)) => {
                    // Like Redis: send the error, then hang up.
                    resp::encode(&resp::Value::error(format!("ERR Protocol error: {msg}")), &mut output);
                    socket.write_all(&output).await?;
                    return Ok(());
                }
            }
        }
        input.drain(..used); // drop the commands we have handled

        // Write the changes to the log before replying, so a client is never
        // told "OK" about a change the log does not have.
        store.lock().unwrap().flush_aof()?;

        if !output.is_empty() {
            socket.write_all(&output).await?;
            output.clear();
        }
    }
}
