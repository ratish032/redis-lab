//! End-to-end replication tests with two real servers.

mod common;

use common::{call, connect, free_port, wait_until, Server};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

/// Waits until `GET key` on `port` gives `expected` (a raw reply).
fn wait_for_value(port: u16, key: &str, expected: &str) {
    let mut c = connect(port);
    wait_until(&format!("{key} to be {expected:?} on port {port}"), || call(&mut c, &["GET", key]) == expected);
}

fn info(port: u16) -> String {
    call(&mut connect(port), &["INFO", "replication"])
}

#[test]
fn replica_copies_master() {
    let (mp, rp) = (free_port(), free_port());
    let _master = Server::start(&["--port", &mp.to_string(), "--no-aof"]);
    let mut m = connect(mp);
    call(&mut m, &["SET", "old", "1"]);
    call(&mut m, &["SET", "temp", "t", "EX", "1000"]);

    let _replica = Server::start(&["--port", &rp.to_string(), "--no-aof", "--replicaof", "127.0.0.1", &mp.to_string()]);
    wait_for_value(rp, "old", "$1\r\n1\r\n"); // from the snapshot
    call(&mut m, &["SET", "new", "2"]);
    call(&mut m, &["INCR", "old"]);
    call(&mut m, &["DEL", "temp"]);
    wait_for_value(rp, "old", "$1\r\n2\r\n"); // from the live stream
    let mut r = connect(rp);
    assert_eq!(call(&mut r, &["GET", "new"]), "$1\r\n2\r\n");
    assert_eq!(call(&mut r, &["EXISTS", "temp"]), ":0\r\n");
    assert_eq!(call(&mut r, &["SET", "x", "1"]), "-READONLY You can't write against a read only replica.\r\n");
    assert!(info(rp).contains("master_link_status:up"));

    // Promote the replica: it keeps the data and accepts writes.
    assert_eq!(call(&mut r, &["REPLICAOF", "NO", "ONE"]), "+OK\r\n");
    assert_eq!(call(&mut r, &["SET", "x", "1"]), "+OK\r\n");
    assert_eq!(call(&mut r, &["GET", "new"]), "$1\r\n2\r\n");
    assert!(info(rp).contains("role:master"));
}

/// A TCP relay between the replica and the master, which the test can cut.
struct Proxy {
    port: u16,
    open: Arc<Mutex<Vec<TcpStream>>>,
}

impl Proxy {
    fn start(target: u16) -> Proxy {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let open = Arc::new(Mutex::new(Vec::new()));
        let list = Arc::clone(&open);
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(client) = client else { continue };
                let upstream = TcpStream::connect(("127.0.0.1", target)).unwrap();
                list.lock().unwrap().extend([client.try_clone().unwrap(), upstream.try_clone().unwrap()]);
                let (mut c1, mut u1) = (client.try_clone().unwrap(), upstream.try_clone().unwrap());
                let (mut c2, mut u2) = (client, upstream);
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut c1, &mut u1);
                    let _ = u1.shutdown(Shutdown::Both);
                });
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut u2, &mut c2);
                    let _ = c2.shutdown(Shutdown::Both);
                });
            }
        });
        Proxy { port, open }
    }

    /// Break every connection going through the proxy.
    fn cut(&self) {
        for s in self.open.lock().unwrap().drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
    }
}

#[test]
fn reconnect_uses_partial_resync() {
    let (mp, rp) = (free_port(), free_port());
    let master = Server::start(&["--port", &mp.to_string(), "--no-aof"]);
    let proxy = Proxy::start(mp);
    let replica = Server::start(&["--port", &rp.to_string(), "--no-aof", "--replicaof", "127.0.0.1", &proxy.port.to_string()]);

    let mut m = connect(mp);
    call(&mut m, &["SET", "a", "1"]);
    wait_for_value(rp, "a", "$1\r\n1\r\n");

    proxy.cut();
    replica.wait_for_output("link to master");
    // Changes made while the replica is away go into the master's backlog.
    call(&mut m, &["SET", "b", "2"]);
    call(&mut m, &["INCR", "a"]);

    // The replica reconnects by itself after a second and catches up.
    wait_for_value(rp, "b", "$1\r\n2\r\n");
    wait_for_value(rp, "a", "$1\r\n2\r\n");
    assert!(replica.printed("partial resync"), "{:?}", replica.output);
    let master_info = info(mp);
    assert!(master_info.contains("sync_full:1\r\n"), "{master_info}");
    assert!(master_info.contains("sync_partial_ok:1\r\n"), "{master_info}");
    drop(master);
}

#[test]
fn replica_keeps_data_across_its_own_restart() {
    let dir = std::env::temp_dir().join(format!("redis-lab-repl-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let aof = dir.join("replica.aof");
    let (mp, rp) = (free_port(), free_port());
    let mut master = Server::start(&["--port", &mp.to_string(), "--no-aof"]);
    let replica_args = ["--port", &rp.to_string(), "--aof", aof.to_str().unwrap(), "--replicaof", "127.0.0.1", &mp.to_string()];
    let mut replica = Server::start(&replica_args);

    let mut m = connect(mp);
    call(&mut m, &["SET", "k", "v"]);
    call(&mut m, &["INCR", "n"]);
    wait_for_value(rp, "n", "$1\r\n1\r\n");

    // With the master gone, a restarted replica still has the data from its AOF.
    master.kill();
    replica.kill();
    let replica = Server::start(&replica_args);
    let mut r = connect(rp);
    assert_eq!(call(&mut r, &["GET", "k"]), "$1\r\nv\r\n");
    assert_eq!(call(&mut r, &["GET", "n"]), "$1\r\n1\r\n");
    assert!(info(rp).contains("master_link_status:down"));
    drop(replica);
    let _ = std::fs::remove_dir_all(&dir);
}
