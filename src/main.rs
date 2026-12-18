//! redis-lab: a small server that speaks the Redis protocol (RESP2).
//!
//! Start it with `cargo run --release` (port 6380), or pass another port:
//! `cargo run --release -- --port 7000`.

mod commands;
mod db;
mod resp;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use db::Store;

const DEFAULT_PORT: u16 = 6380;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let port = port_from_args().unwrap_or(DEFAULT_PORT);
    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    println!("redis-lab listening on 127.0.0.1:{port}");

    // One store shared by every client. `Arc` lets many tasks hold it;
    // `Mutex` lets only one of them change it at a time.
    let store = Arc::new(Mutex::new(Store::new()));

    // Background task: remove expired keys every 100 ms.
    let sweeper_store = Arc::clone(&store);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tick.tick().await;
            sweeper_store.lock().unwrap().sweep(Instant::now());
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

/// Read `--port N` from the command line, if given.
fn port_from_args() -> Option<u16> {
    let args: Vec<String> = std::env::args().collect();
    let i = args.iter().position(|a| a == "--port")?;
    args.get(i + 1)?.parse().ok()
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

        if !output.is_empty() {
            socket.write_all(&output).await?;
            output.clear();
        }
    }
}
