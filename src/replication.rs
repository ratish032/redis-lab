//! Replication: a second server (the replica) keeps a live copy of the data
//! of a main server (the master), using the same protocol as Redis.
//!
//! How a replica joins:
//!   replica -> master   PING                         (is it alive?)
//!   replica -> master   REPLCONF listening-port 6381 (for INFO on the master)
//!   replica -> master   REPLCONF capa psync2         (what the replica understands)
//!   replica -> master   PSYNC <replid> <offset>      (where it got to last time)
//!
//! Every master has a replication ID (`replid`, 40 hex characters) and counts
//! the bytes of changes it has sent so far (the `offset`). A replica
//! remembers both. When it reconnects:
//! - If the master still has the missing bytes in its backlog (a buffer of
//!   recent changes), it answers `+CONTINUE` and sends only those bytes: a
//!   "partial resync".
//! - Otherwise it answers `+FULLRESYNC <replid> <offset>` and sends a snapshot
//!   of all its data in RDB form (see rdb.rs): a "full resync".
//!
//! After that, the master forwards every change (the same bytes it writes to
//! the AOF) and the replica runs them. Once a second the replica reports how
//! far it got with `REPLCONF ACK <offset>`.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::commands::{self, Source};
use crate::db::Store;
use crate::rdb;
use crate::resp::{self, Value};

/// How many recent bytes of changes a master keeps for partial resyncs.
/// Redis uses 1 MB by default too.
const BACKLOG_SIZE: usize = 1024 * 1024;

/// The replication part of the server's state. It lives inside the `Store`,
/// under the same lock, so changes reach replicas in the order they happened.
pub struct Replication {
    pub role: Role,
    /// Goes up by one every time REPLICAOF changes the role. A replica task
    /// started for an older role sees the number has changed, and stops.
    generation: u64,
    full_syncs: u64,
    partial_syncs: u64,
}

pub enum Role {
    Master(MasterState),
    Replica(ReplicaState),
}

pub struct MasterState {
    replid: String,
    /// Bytes of changes sent since this replid began.
    offset: u64,
    /// Created when the first replica connects, as in Redis. Until then
    /// changes are not kept, which saves work on a server with no replicas.
    backlog: Option<Backlog>,
    replicas: Vec<ReplicaLink>,
}

/// A connected replica, seen from the master.
struct ReplicaLink {
    /// Changes are put here; the replica's connection task sends them on.
    sender: mpsc::UnboundedSender<Arc<[u8]>>,
    ip: String,
    port: u16,
    /// The offset the replica last said it reached.
    acked: Arc<AtomicU64>,
}

pub struct ReplicaState {
    host: String,
    port: u16,
    link_up: bool,
    /// The master's replid and how far we got, or None before the first sync.
    replid: Option<String>,
    offset: u64,
    task: Option<JoinHandle<()>>,
}

impl Default for Replication {
    fn default() -> Replication {
        Replication {
            role: Role::Master(MasterState::new(0)),
            generation: 0,
            full_syncs: 0,
            partial_syncs: 0,
        }
    }
}

#[cfg(test)]
impl ReplicaState {
    pub fn for_test() -> ReplicaState {
        ReplicaState { host: "127.0.0.1".into(), port: 1, link_up: false, replid: None, offset: 0, task: None }
    }
}

impl MasterState {
    fn new(offset: u64) -> MasterState {
        MasterState { replid: new_replid(), offset, backlog: None, replicas: Vec::new() }
    }
}

impl Replication {
    pub fn is_replica(&self) -> bool {
        matches!(self.role, Role::Replica(_))
    }

    /// True if changes must be logged for replicas: this is a master that
    /// has had a replica.
    pub fn wants_changes(&self) -> bool {
        matches!(&self.role, Role::Master(m) if m.backlog.is_some())
    }

    /// Send changes to every replica (on a master; a replica does nothing).
    pub fn feed(&mut self, bytes: &[u8]) {
        let Role::Master(m) = &mut self.role else {
            return;
        };
        let Some(backlog) = &mut m.backlog else {
            return;
        };
        backlog.push(bytes);
        m.offset += bytes.len() as u64;
        if m.replicas.is_empty() {
            return;
        }
        let shared: Arc<[u8]> = Arc::from(bytes);
        // A replica whose connection has closed is dropped from the list.
        m.replicas.retain(|r| r.sender.send(Arc::clone(&shared)).is_ok());
    }

    /// Masters send PING every 10 seconds, so replicas can tell the link is
    /// still alive even when there are no changes.
    pub fn ping_replicas(&mut self) {
        if matches!(&self.role, Role::Master(m) if !m.replicas.is_empty()) {
            self.feed(b"*1\r\n$4\r\nPING\r\n");
        }
    }

    /// The text of `INFO replication`, in the same "name:value" form as Redis.
    pub fn info(&mut self) -> String {
        let mut out = String::from("# Replication\r\n");
        match &mut self.role {
            Role::Master(m) => {
                m.replicas.retain(|r| !r.sender.is_closed());
                out += "role:master\r\n";
                out += &format!("connected_slaves:{}\r\n", m.replicas.len());
                for (i, r) in m.replicas.iter().enumerate() {
                    out += &format!(
                        "slave{i}:ip={},port={},state=online,offset={},lag=0\r\n",
                        r.ip,
                        r.port,
                        r.acked.load(Ordering::Relaxed)
                    );
                }
                out += &format!("master_replid:{}\r\nmaster_repl_offset:{}\r\n", m.replid, m.offset);
            }
            Role::Replica(r) => {
                out += "role:slave\r\n";
                out += &format!("master_host:{}\r\nmaster_port:{}\r\n", r.host, r.port);
                out += &format!("master_link_status:{}\r\n", if r.link_up { "up" } else { "down" });
                out += &format!(
                    "master_replid:{}\r\nmaster_repl_offset:{}\r\n",
                    r.replid.as_deref().unwrap_or("?"),
                    r.offset
                );
            }
        }
        out += &format!("sync_full:{}\r\nsync_partial_ok:{}\r\n", self.full_syncs, self.partial_syncs);
        out
    }
}

/// The last `BACKLOG_SIZE` bytes of changes, and where they sit in the
/// stream of all changes.
struct Backlog {
    bytes: VecDeque<u8>,
    /// Offset just after the last byte held.
    end: u64,
}

impl Backlog {
    fn new(end: u64) -> Backlog {
        Backlog { bytes: VecDeque::new(), end }
    }

    fn push(&mut self, data: &[u8]) {
        self.bytes.extend(data);
        self.end += data.len() as u64;
        let excess = self.bytes.len().saturating_sub(BACKLOG_SIZE);
        self.bytes.drain(..excess);
    }

    /// Every byte from offset `start` on, if the backlog still has them all.
    fn since(&self, start: u64) -> Option<Vec<u8>> {
        let first = self.end - self.bytes.len() as u64;
        if start < first || start > self.end {
            return None;
        }
        Some(self.bytes.range((start - first) as usize..).copied().collect())
    }
}

/// A new random replication ID: 40 hex characters.
fn new_replid() -> String {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut id = String::new();
    for i in 0..3u64 {
        // RandomState starts from random keys, so these hashes are unpredictable.
        let mut h = RandomState::new().build_hasher();
        h.write_u64(i);
        h.write_u128(nanos);
        id += &format!("{:016x}", h.finish());
    }
    id.truncate(40);
    id
}

// ----- Commands handled per connection -----

/// REPLCONF from a replica during its handshake. Returns the reply, or None
/// for `REPLCONF ACK`, which gets no reply.
pub fn replconf(args: &[Vec<u8>], listening_port: &mut Option<u16>) -> Option<Value> {
    let option = args.first().map(|a| String::from_utf8_lossy(a).to_ascii_lowercase());
    match option.as_deref() {
        Some("listening-port") => {
            *listening_port = args.get(1).and_then(|p| std::str::from_utf8(p).ok()?.parse().ok());
            Some(Value::Simple("OK".into()))
        }
        Some("ack") | Some("getack") => None,
        Some(_) => Some(Value::Simple("OK".into())), // capa and others: noted, not needed
        None => Some(Value::error("ERR wrong number of arguments for 'replconf' command")),
    }
}

/// REPLICAOF host port: become a replica of that server.
/// REPLICAOF NO ONE: stop being a replica and accept writes again.
pub fn replicaof(store: &Arc<Mutex<Store>>, args: &[Vec<u8>], my_port: u16) -> Value {
    let [host, port] = args else {
        return Value::error("ERR wrong number of arguments for 'replicaof' command");
    };
    let host = String::from_utf8_lossy(host).to_string();
    let port_text = String::from_utf8_lossy(port).to_ascii_lowercase();
    let mut s = store.lock().unwrap();
    let repl = &mut s.repl;

    if host.eq_ignore_ascii_case("no") && port_text == "one" {
        if let Role::Replica(r) = &mut repl.role {
            if let Some(task) = r.task.take() {
                task.abort();
            }
            repl.generation += 1;
            // Keep counting from where the replica got to, under a new ID,
            // because from now on this server's changes are its own.
            let offset = r.offset;
            repl.role = Role::Master(MasterState::new(offset));
            println!("replication: now a master");
        }
        return Value::Simple("OK".into());
    }

    let Ok(port) = port_text.parse::<u16>() else {
        return Value::error("ERR Invalid master port");
    };
    let (replid, offset) = match &mut repl.role {
        Role::Replica(r) if r.host == host && r.port == port => {
            return Value::Simple("OK Already connected to specified master".into());
        }
        Role::Replica(r) => {
            if let Some(task) = r.task.take() {
                task.abort();
            }
            (r.replid.clone(), r.offset)
        }
        // Dropping the replica list closes their connections.
        Role::Master(m) => (Some(m.replid.clone()), m.offset),
    };
    repl.generation += 1;
    let generation = repl.generation;
    let task = tokio::spawn(run_replica(Arc::clone(store), generation, host.clone(), port, my_port));
    repl.role = Role::Replica(ReplicaState { host, port, link_up: false, replid, offset, task: Some(task) });
    Value::Simple("OK".into())
}

// ----- Master side: serving one replica -----

/// Serve a replica that sent PSYNC on this connection, until it disconnects.
pub async fn serve_replica(
    mut socket: TcpStream,
    store: Arc<Mutex<Store>>,
    args: &[Vec<u8>],
    listening_port: Option<u16>,
) -> std::io::Result<()> {
    let ip = socket.peer_addr().map(|a| a.ip().to_string()).unwrap_or_default();
    let wanted_id = args.first().map(|a| String::from_utf8_lossy(a).to_string()).unwrap_or_default();
    // The replica asks for the next byte it needs; offsets in PSYNC count from 1.
    let wanted_offset: Option<u64> = args
        .get(1)
        .and_then(|a| std::str::from_utf8(a).ok()?.parse::<i64>().ok())
        .filter(|&n| n >= 1)
        .map(|n| n as u64 - 1);

    let (sender, mut changes) = mpsc::unbounded_channel::<Arc<[u8]>>();
    let acked = Arc::new(AtomicU64::new(0));

    let link = ReplicaLink { sender, ip: ip.clone(), port: listening_port.unwrap_or(0), acked: Arc::clone(&acked) };
    let Some(first_message) = start_sync(&store, &wanted_id, wanted_offset, link)? else {
        let reply = b"-ERR this server is itself a replica; chained replicas are not supported\r\n";
        return socket.write_all(reply).await;
    };
    let kind = if first_message.starts_with(b"+CONTINUE") { "partial" } else { "full" };
    println!("replication: replica {ip}:{} connected ({kind} resync)", listening_port.unwrap_or(0));
    socket.write_all(&first_message).await?;

    let mut input = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        tokio::select! {
            change = changes.recv() => {
                // None: the master dropped us (it became a replica itself).
                let Some(bytes) = change else { return Ok(()) };
                socket.write_all(&bytes).await?;
            }
            read = socket.read(&mut chunk) => {
                let n = read?;
                if n == 0 {
                    println!("replication: replica {ip}:{} disconnected", listening_port.unwrap_or(0));
                    return Ok(());
                }
                input.extend_from_slice(&chunk[..n]);
                // The replica only sends REPLCONF ACK <offset>.
                while let Ok(Some((msg, len))) = resp::parse(&input) {
                    input.drain(..len);
                    if let Some(offset) = ack_offset(&msg) {
                        acked.store(offset, Ordering::Relaxed);
                    }
                }
            }
        }
    }
}

/// Decide between a partial and a full resync, build the first message for
/// the replica, and add it to the list of replicas. Returns None if this
/// server is itself a replica.
///
/// All of it happens under one lock, so no change can slip in between the
/// snapshot (or backlog) and the start of the live stream.
fn start_sync(
    store: &Mutex<Store>,
    wanted_id: &str,
    wanted_offset: Option<u64>,
    link: ReplicaLink,
) -> std::io::Result<Option<Vec<u8>>> {
    let mut s = store.lock().unwrap();
    // Changes already made but not yet sent must go out before the snapshot
    // is taken, or the replica would get them twice.
    s.flush_log()?;
    let missing = match &s.repl.role {
        Role::Master(m) if wanted_id == m.replid => {
            wanted_offset.and_then(|o| m.backlog.as_ref()?.since(o))
        }
        Role::Master(_) => None,
        Role::Replica(_) => return Ok(None),
    };
    // A full resync needs a copy of all the data.
    let snapshot = if missing.is_none() { s.snapshot(commands::now_ms()) } else { Vec::new() };
    let repl = &mut s.repl;
    let Role::Master(m) = &mut repl.role else { unreachable!("checked above") };
    // From now on, keep recent changes for partial resyncs.
    let offset = m.offset;
    m.backlog.get_or_insert_with(|| Backlog::new(offset));
    let message = match missing {
        Some(missing) => {
            repl.partial_syncs += 1;
            let mut msg = format!("+CONTINUE {}\r\n", m.replid).into_bytes();
            msg.extend(missing);
            msg
        }
        None => {
            repl.full_syncs += 1;
            let file = rdb::write(&snapshot);
            let mut msg = format!("+FULLRESYNC {} {}\r\n${}\r\n", m.replid, m.offset, file.len()).into_bytes();
            msg.extend(file); // no "\r\n" after the file: that is how Redis does it
            msg
        }
    };
    m.replicas.push(link);
    Ok(Some(message))
}

/// The offset in a `REPLCONF ACK <offset>` message.
fn ack_offset(msg: &Value) -> Option<u64> {
    let Value::Array(Some(items)) = msg else { return None };
    match items.as_slice() {
        [Value::Bulk(Some(a)), Value::Bulk(Some(b)), Value::Bulk(Some(n))]
            if a.eq_ignore_ascii_case(b"REPLCONF") && b.eq_ignore_ascii_case(b"ACK") =>
        {
            std::str::from_utf8(n).ok()?.parse().ok()
        }
        _ => None,
    }
}

// ----- Replica side: following a master -----

/// Lock the store, but only if REPLICAOF has not changed the role since this
/// task was started.
fn lock_if_current(store: &Mutex<Store>, generation: u64) -> Option<MutexGuard<'_, Store>> {
    let s = store.lock().unwrap();
    (s.repl.generation == generation).then_some(s)
}

/// Follow the master forever, reconnecting a second after any failure.
async fn run_replica(store: Arc<Mutex<Store>>, generation: u64, host: String, port: u16, my_port: u16) {
    loop {
        if let Err(e) = follow_master(&store, generation, &host, port, my_port).await {
            println!("replication: link to master {host}:{port} lost: {e}");
        }
        match lock_if_current(&store, generation) {
            Some(mut s) => {
                if let Role::Replica(r) = &mut s.repl.role {
                    r.link_up = false;
                }
            }
            None => return,
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

type Error = Box<dyn std::error::Error + Send + Sync>;

async fn follow_master(
    store: &Mutex<Store>,
    generation: u64,
    host: &str,
    port: u16,
    my_port: u16,
) -> Result<(), Error> {
    let mut link = Link { socket: TcpStream::connect((host, port)).await?, input: Vec::new() };

    link.send(&["PING"]).await?;
    link.expect("+PONG").await?;
    link.send(&["REPLCONF", "listening-port", &my_port.to_string()]).await?;
    link.expect("+OK").await?;
    link.send(&["REPLCONF", "capa", "psync2"]).await?;
    link.expect("+OK").await?;

    let (replid, offset) = {
        let s = lock_if_current(store, generation).ok_or("role changed")?;
        let Role::Replica(r) = &s.repl.role else { return Err("not a replica".into()) };
        (r.replid.clone(), r.offset)
    };
    match &replid {
        Some(id) => link.send(&["PSYNC", id, &(offset + 1).to_string()]).await?,
        None => link.send(&["PSYNC", "?", "-1"]).await?,
    }

    let answer = link.line().await?;
    if let Some(rest) = answer.strip_prefix("+FULLRESYNC ") {
        let mut words = rest.split(' ');
        let new_id = words.next().ok_or("FULLRESYNC without an ID")?.to_string();
        let new_offset: u64 = words.next().ok_or("FULLRESYNC without an offset")?.parse()?;
        let size_line = link.line().await?;
        let size: usize = size_line.strip_prefix('$').ok_or("expected the snapshot size")?.parse()?;
        let file = link.take(size).await?;
        let entries = rdb::read(&file)?;

        let mut s = lock_if_current(store, generation).ok_or("role changed")?;
        let count = entries.len();
        s.replace_all(entries);
        // The AOF must now hold the new data set, not the old one.
        s.rewrite_aof(commands::now_ms())?;
        if let Role::Replica(r) = &mut s.repl.role {
            r.replid = Some(new_id);
            r.offset = new_offset;
            r.link_up = true;
        }
        println!("replication: full resync from {host}:{port}, {count} keys loaded");
    } else if let Some(rest) = answer.strip_prefix("+CONTINUE") {
        let mut s = lock_if_current(store, generation).ok_or("role changed")?;
        if let Role::Replica(r) = &mut s.repl.role {
            // The master may announce a new ID (after a failover in Redis).
            if let Some(id) = rest.split_whitespace().next() {
                r.replid = Some(id.to_string());
            }
            r.link_up = true;
        }
        println!("replication: partial resync from {host}:{port}");
    } else {
        return Err(format!("master refused PSYNC: {answer}").into());
    }

    // From here on, the master streams changes. Run each one, count its bytes,
    // and once a second say how far we are.
    let mut ack_timer = tokio::time::interval(Duration::from_secs(1));
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let mut ack_now = None;
        {
            let mut s = lock_if_current(store, generation).ok_or("role changed")?;
            while let Some((command, len)) = resp::parse(&link.input).map_err(|e| e.0)? {
                link.input.drain(..len);
                let Role::Replica(r) = &s.repl.role else { return Err("not a replica".into()) };
                let offset_before = r.offset;
                if is_getack(&command) {
                    // The master asks "how far are you?". The answer does not
                    // count this request itself, as in Redis.
                    ack_now = Some(offset_before);
                } else {
                    // Replies are not sent back: the master does not want them.
                    commands::execute_on(command, &mut s, Source::Internal);
                }
                if let Role::Replica(r) = &mut s.repl.role {
                    r.offset = offset_before + len as u64;
                }
            }
            s.flush_log()?; // into this replica's own AOF
        }
        if let Some(offset) = ack_now {
            link.send(&["REPLCONF", "ACK", &offset.to_string()]).await?;
        }
        tokio::select! {
            read = link.socket.read(&mut chunk) => {
                let n = read?;
                if n == 0 {
                    return Err("master closed the connection".into());
                }
                link.input.extend_from_slice(&chunk[..n]);
            }
            _ = ack_timer.tick() => {
                let offset = {
                    let s = lock_if_current(store, generation).ok_or("role changed")?;
                    match &s.repl.role { Role::Replica(r) => r.offset, _ => return Ok(()) }
                };
                link.send(&["REPLCONF", "ACK", &offset.to_string()]).await?;
            }
        }
    }
}

fn is_getack(command: &Value) -> bool {
    let Value::Array(Some(items)) = command else { return false };
    matches!(items.as_slice(), [Value::Bulk(Some(a)), Value::Bulk(Some(b)), ..]
        if a.eq_ignore_ascii_case(b"REPLCONF") && b.eq_ignore_ascii_case(b"GETACK"))
}

/// The replica's connection to its master, with a buffer of bytes read but
/// not yet used.
struct Link {
    socket: TcpStream,
    input: Vec<u8>,
}

impl Link {
    async fn send(&mut self, words: &[&str]) -> std::io::Result<()> {
        let mut out = Vec::new();
        resp::encode(&Value::Array(Some(words.iter().map(|w| Value::bulk(*w)).collect())), &mut out);
        self.socket.write_all(&out).await
    }

    async fn fill(&mut self) -> Result<(), Error> {
        let mut chunk = [0u8; 16 * 1024];
        let n = self.socket.read(&mut chunk).await?;
        if n == 0 {
            return Err("master closed the connection".into());
        }
        self.input.extend_from_slice(&chunk[..n]);
        Ok(())
    }

    /// The next non-empty line. While preparing a snapshot, Redis sends bare
    /// newlines to show it is still alive; those are skipped.
    async fn line(&mut self) -> Result<String, Error> {
        loop {
            if let Some(end) = self.input.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.input.drain(..=end).collect();
                let text = String::from_utf8_lossy(&line).trim_end().to_string();
                if !text.is_empty() {
                    return Ok(text);
                }
                continue;
            }
            self.fill().await?;
        }
    }

    async fn expect(&mut self, wanted: &str) -> Result<(), Error> {
        let line = self.line().await?;
        if line != wanted {
            return Err(format!("expected {wanted}, master said {line}").into());
        }
        Ok(())
    }

    async fn take(&mut self, n: usize) -> Result<Vec<u8>, Error> {
        while self.input.len() < n {
            self.fill().await?;
        }
        Ok(self.input.drain(..n).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backlog_keeps_recent_bytes() {
        let mut b = Backlog::new(100);
        b.push(b"hello");
        assert_eq!(b.end, 105);
        assert_eq!(b.since(100).unwrap(), b"hello");
        assert_eq!(b.since(103).unwrap(), b"lo");
        assert_eq!(b.since(105).unwrap(), b"", "up to date: nothing missing");
        assert_eq!(b.since(99), None, "too old");
        assert_eq!(b.since(106), None, "from the future");
    }

    #[test]
    fn backlog_forgets_old_bytes() {
        let mut b = Backlog::new(0);
        b.push(&vec![1u8; BACKLOG_SIZE]);
        b.push(b"xyz");
        assert_eq!(b.bytes.len(), BACKLOG_SIZE);
        assert_eq!(b.since(2), None);
        assert_eq!(b.since(3).unwrap().len(), BACKLOG_SIZE);
        assert_eq!(&b.since(BACKLOG_SIZE as u64).unwrap()[..], b"xyz");
    }

    #[test]
    fn feed_moves_offset_once_backlog_exists() {
        let mut r = Replication::default();
        assert!(!r.wants_changes());
        r.feed(b"ignored");
        if let Role::Master(m) = &mut r.role {
            assert_eq!(m.offset, 0, "no replica yet: nothing kept");
            m.backlog = Some(Backlog::new(0));
        }
        assert!(r.wants_changes());
        r.feed(b"abc");
        let Role::Master(m) = &r.role else { panic!() };
        assert_eq!(m.offset, 3);
        assert_eq!(m.backlog.as_ref().unwrap().since(0).unwrap(), b"abc");
    }

    #[test]
    fn replids_are_40_hex_and_differ() {
        let (a, b) = (new_replid(), new_replid());
        assert_eq!(a.len(), 40);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(a, b);
    }

    #[test]
    fn replconf_replies() {
        let mut port = None;
        let ok = Some(Value::Simple("OK".into()));
        assert_eq!(replconf(&[b"listening-port".to_vec(), b"6381".to_vec()], &mut port), ok);
        assert_eq!(port, Some(6381));
        assert_eq!(replconf(&[b"capa".to_vec(), b"psync2".to_vec()], &mut port), ok);
        assert_eq!(replconf(&[b"ACK".to_vec(), b"10".to_vec()], &mut port), None);
    }

    #[test]
    fn reads_ack_and_getack() {
        let msg = |w: &[&str]| Value::Array(Some(w.iter().map(|x| Value::bulk(*x)).collect()));
        assert_eq!(ack_offset(&msg(&["REPLCONF", "ACK", "42"])), Some(42));
        assert_eq!(ack_offset(&msg(&["REPLCONF", "GETACK", "*"])), None);
        assert!(is_getack(&msg(&["replconf", "getack", "*"])));
        assert!(!is_getack(&msg(&["SET", "a", "b"])));
    }
}
