//! End-to-end test: run the real server, kill it without warning, start it
//! again, and check the data came back from the append-only file.

mod common;

use common::{call, connect, free_port, Server};
use std::time::Duration;

#[test]
fn data_survives_a_crash() {
    let dir = std::env::temp_dir().join(format!("redis-lab-it-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let aof = dir.join("test.aof");
    let aof = aof.to_str().unwrap();
    let port = free_port();
    let args = ["--port", &port.to_string(), "--aof", aof];

    let mut server = Server::start(&args);
    let mut c = connect(port);
    assert_eq!(call(&mut c, &["SET", "name", "lab"]), "+OK\r\n");
    assert_eq!(call(&mut c, &["INCR", "hits"]), ":1\r\n");
    assert_eq!(call(&mut c, &["INCR", "hits"]), ":2\r\n");
    assert_eq!(call(&mut c, &["SET", "gone", "x"]), "+OK\r\n");
    assert_eq!(call(&mut c, &["DEL", "gone"]), ":1\r\n");
    assert_eq!(call(&mut c, &["SET", "later", "y", "EX", "1000"]), "+OK\r\n");
    assert_eq!(call(&mut c, &["SET", "brief", "z", "PX", "100"]), "+OK\r\n");
    // Like a crash: no chance to save anything on the way out.
    server.kill();

    std::thread::sleep(Duration::from_millis(150)); // let "brief" expire
    let server = Server::start(&args);
    assert!(server.printed("loaded 7 commands"), "{:?}", server.output);
    let mut c = connect(port);
    assert_eq!(call(&mut c, &["GET", "name"]), "$3\r\nlab\r\n");
    assert_eq!(call(&mut c, &["GET", "hits"]), "$1\r\n2\r\n");
    assert_eq!(call(&mut c, &["EXISTS", "gone"]), ":0\r\n");
    assert_eq!(call(&mut c, &["GET", "later"]), "$1\r\ny\r\n");
    assert_eq!(call(&mut c, &["GET", "brief"]), "$-1\r\n");
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}
