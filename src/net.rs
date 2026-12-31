// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! The NodusFS network service: POSIX trees on namespace heads over HTTP/1.1, for machines that do not share a disk
//! (CI runners, sandboxes on other hosts). One store serves many namespaces; a token names one namespace and a
//! permission, and nothing in a request can reach another namespace's content.
//!
//! Token: `v1.<ns>.<r|rw>.<hex HMAC-SHA256(secret, "nodusfs-token:v1:<ns>:<perm>")>`; `ns` is 1-64 of
//! `[A-Za-z0-9_-]`. Endpoints (the path's namespace must be the token's):
//!
//! - `GET  /v1/ns/<ns>/head` (r): `{"layer": id or null, "entries": [...]}`
//! - `POST /v1/ns/<ns>/chunks` (r): body `<layer>\n<addr>\n...`; the layer must be one of the namespace's recent
//!   heads and every address one of its chunks. Answer: frames `<64 hex addr><u32 BE length><stored bytes>`.
//! - `POST /v1/ns/<ns>/missing` (rw): body `<addr>\n...`; answers the addresses the namespace cannot use yet (not in
//!   its head and not uploaded by it). The answer never depends on other namespaces' content.
//! - `POST /v1/ns/<ns>/upload` (rw): frames; each chunk must decompress to its address. Uploaded chunks become
//!   usable by this namespace's publishes for an hour.
//! - `POST /v1/ns/<ns>/publish` (rw): `{"upserts": [...], "deletes": [...]}`; every upsert chunk must be in the head
//!   or uploaded by this namespace. Merged onto the current head (`NodusStore::publish_tree`).

use crate::chunk;
use crate::layer::EntryManifest;
use crate::posix::{self, FileStat, MaterializeOptions};
use crate::store::NodusStore;
use crate::{Addr, FsError, LayerId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const RECENT_HEADS: usize = 16;
const UPLOAD_TTL: Duration = Duration::from_secs(3600);
const MAX_HEADER: usize = 64 * 1024;

// ---- tokens ----------------------------------------------------------------------------------------------------

pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k = [0u8; 64];
    if key.len() > 64 {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(k.map(|b| b ^ 0x36));
    inner.update(msg);
    let mut outer = Sha256::new();
    outer.update(k.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}

pub fn valid_ns(ns: &str) -> bool {
    (1..=64).contains(&ns.len()) && ns.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Perm {
    Read,
    ReadWrite,
}

impl Perm {
    fn as_str(self) -> &'static str {
        match self {
            Perm::Read => "r",
            Perm::ReadWrite => "rw",
        }
    }
}

pub fn mint(secret: &[u8], ns: &str, perm: Perm) -> Result<String, FsError> {
    if !valid_ns(ns) {
        return Err(FsError::BadLayer(format!("invalid namespace {ns:?}")));
    }
    let mac = hmac_sha256(secret, format!("nodusfs-token:v1:{ns}:{}", perm.as_str()).as_bytes());
    Ok(format!("v1.{ns}.{}.{}", perm.as_str(), chunk::hex(&mac)))
}

/// The namespace and permission a token grants, or None. Compares the MAC in constant time.
pub fn verify(secret: &[u8], token: &str) -> Option<(String, Perm)> {
    let mut parts = token.split('.');
    let (v, ns, perm, mac) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    if v != "v1" || parts.next().is_some() || !valid_ns(ns) {
        return None;
    }
    let perm = match perm {
        "r" => Perm::Read,
        "rw" => Perm::ReadWrite,
        _ => return None,
    };
    let want = mint(secret, ns, perm).ok()?;
    let want_mac = want.rsplit('.').next()?;
    if want_mac.len() != mac.len() {
        return None;
    }
    let diff = want_mac.bytes().zip(mac.bytes()).fold(0u8, |d, (a, b)| d | (a ^ b));
    (diff == 0).then(|| (ns.to_owned(), perm))
}

/// Namespace and permission from a token without checking the MAC (client side, to build paths).
pub fn token_ns(token: &str) -> Result<String, FsError> {
    let ns = token.split('.').nth(1).unwrap_or("");
    if !valid_ns(ns) {
        return Err(FsError::BadLayer("malformed token".into()));
    }
    Ok(ns.to_owned())
}

// ---- frames ------------------------------------------------------------------------------------------------------

fn put_frame(out: &mut Vec<u8>, addr: &str, stored: &[u8]) {
    out.extend_from_slice(addr.as_bytes());
    out.extend_from_slice(&(stored.len() as u32).to_be_bytes());
    out.extend_from_slice(stored);
}

fn read_frames(mut body: &[u8]) -> Result<Vec<(Addr, Vec<u8>)>, FsError> {
    let mut out = Vec::new();
    while !body.is_empty() {
        if body.len() < 68 {
            return Err(FsError::Corrupt("truncated frame".into()));
        }
        let addr = std::str::from_utf8(&body[..64]).map_err(|_| FsError::Corrupt("frame address".into()))?;
        if !addr.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) {
            return Err(FsError::Corrupt("frame address".into()));
        }
        let len = u32::from_be_bytes(body[64..68].try_into().unwrap()) as usize;
        if body.len() < 68 + len {
            return Err(FsError::Corrupt("truncated frame".into()));
        }
        out.push((addr.to_owned(), body[68..68 + len].to_vec()));
        body = &body[68 + len..];
    }
    Ok(out)
}

fn addr_lines(body: &[u8]) -> Result<Vec<Addr>, FsError> {
    let text = std::str::from_utf8(body).map_err(|_| FsError::Corrupt("address list".into()))?;
    text.lines()
        .filter(|l| !l.is_empty())
        .map(|l| {
            if l.len() == 64 && l.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
                Ok(l.to_owned())
            } else {
                Err(FsError::Corrupt(format!("bad address {l:?}")))
            }
        })
        .collect()
}

// ---- server ------------------------------------------------------------------------------------------------------

pub struct ServerConfig {
    pub store: Arc<NodusStore>,
    /// Directory for per-namespace head history (survives restarts).
    pub state_dir: PathBuf,
    pub secret: Vec<u8>,
    pub max_tree_bytes: u64,
    pub max_body_bytes: usize,
}

#[derive(Default)]
struct Ns {
    loaded: bool,
    recent: VecDeque<LayerId>,
    chunk_sets: HashMap<String, Arc<HashSet<Addr>>>,
    uploaded: HashMap<Addr, Instant>,
}

pub struct Server {
    cfg: ServerConfig,
    spaces: Mutex<HashMap<String, Ns>>,
}

struct Reply(u16, Vec<u8>);

fn err(code: u16, msg: impl std::fmt::Display) -> Reply {
    Reply(code, serde_json::to_vec(&serde_json::json!({ "error": msg.to_string() })).unwrap())
}

fn fs_err(e: FsError) -> Reply {
    match e {
        FsError::NotFound(m) => err(404, m),
        FsError::BadLayer(m) | FsError::Conflict(m) => err(409, m),
        FsError::Corrupt(m) => err(400, m),
        FsError::Io(e) => err(500, e),
    }
}

#[derive(Serialize, Deserialize)]
pub struct Head {
    pub layer: Option<String>,
    pub entries: Vec<EntryManifest>,
}

#[derive(Serialize, Deserialize)]
pub struct Publish {
    pub upserts: Vec<EntryManifest>,
    pub deletes: Vec<String>,
}

impl Server {
    pub fn new(cfg: ServerConfig) -> Result<Arc<Server>, FsError> {
        std::fs::create_dir_all(&cfg.state_dir)?;
        Ok(Arc::new(Server { cfg, spaces: Mutex::new(HashMap::new()) }))
    }

    pub fn serve(self: &Arc<Self>, listen: &str) -> std::io::Result<()> {
        let listener = TcpListener::bind(listen)?;
        for conn in listener.incoming() {
            let Ok(conn) = conn else { continue };
            let me = self.clone();
            std::thread::spawn(move || {
                let _ = me.connection(conn);
            });
        }
        Ok(())
    }

    fn history_path(&self, ns: &str) -> PathBuf {
        self.cfg.state_dir.join(format!("{ns}.history"))
    }

    /// Load the namespace's recent heads once, from its history file and the store's head.
    fn with_ns<T>(&self, ns: &str, f: impl FnOnce(&mut Ns) -> T) -> Result<T, FsError> {
        let mut spaces = self.spaces.lock().unwrap();
        let space = spaces.entry(ns.to_owned()).or_default();
        if !space.loaded {
            if let Ok(text) = std::fs::read_to_string(self.history_path(ns)) {
                for line in text.lines().filter(|l| !l.is_empty()) {
                    space.recent.push_back(LayerId(line.to_owned()));
                    if space.recent.len() > RECENT_HEADS {
                        space.recent.pop_front();
                    }
                }
            }
            if let Some(h) = self.cfg.store.swarm_head(ns)? {
                if !space.recent.contains(&h) {
                    space.recent.push_back(h);
                }
            }
            space.loaded = true;
        }
        space.uploaded.retain(|_, t| t.elapsed() < UPLOAD_TTL);
        Ok(f(space))
    }

    fn chunk_set(&self, ns: &str, layer: &LayerId) -> Result<Arc<HashSet<Addr>>, FsError> {
        if let Some(s) = self.with_ns(ns, |n| n.chunk_sets.get(&layer.0).cloned())? {
            return Ok(s);
        }
        let m = self.cfg.store.manifest_for(layer)?;
        let set: Arc<HashSet<Addr>> = Arc::new(m.entries.iter().flat_map(|e| e.chunks.iter().cloned()).collect());
        self.with_ns(ns, |n| {
            n.chunk_sets.retain(|id, _| n.recent.iter().any(|r| &r.0 == id));
            n.chunk_sets.insert(layer.0.clone(), set.clone());
        })?;
        Ok(set)
    }

    fn head_set(&self, ns: &str) -> Result<Arc<HashSet<Addr>>, FsError> {
        match self.cfg.store.swarm_head(ns)? {
            Some(h) => self.chunk_set(ns, &h),
            None => Ok(Arc::new(HashSet::new())),
        }
    }

    fn handle(&self, method: &str, path: &str, token: Option<&str>, body: &[u8]) -> Reply {
        let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        let (ns, op) = match parts.as_slice() {
            ["v1", "ns", ns, op] => (*ns, *op),
            ["healthz"] => return Reply(200, b"ok\n".to_vec()),
            _ => return err(404, "no such endpoint"),
        };
        let Some((tok_ns, perm)) = token.and_then(|t| verify(&self.cfg.secret, t)) else {
            return err(401, "missing or invalid token");
        };
        if tok_ns != ns {
            return err(403, "token is for another namespace");
        }
        let write = matches!(op, "missing" | "upload" | "publish");
        if write && perm != Perm::ReadWrite {
            return err(403, "read-only token");
        }
        let result = match (method, op) {
            ("GET", "head") => self.head(ns),
            ("POST", "chunks") => self.chunks(ns, body),
            ("POST", "missing") => self.missing(ns, body),
            ("POST", "upload") => self.upload(ns, body),
            ("POST", "publish") => self.publish(ns, body),
            _ => return err(405, "method not allowed"),
        };
        result.unwrap_or_else(fs_err)
    }

    fn head(&self, ns: &str) -> Result<Reply, FsError> {
        let head = self.cfg.store.swarm_head(ns)?;
        let entries = match &head {
            Some(h) => {
                self.with_ns(ns, |n| {
                    if !n.recent.contains(h) {
                        n.recent.push_back(h.clone());
                    }
                })?;
                self.cfg.store.manifest_for(h)?.entries.clone()
            }
            None => Vec::new(),
        };
        Ok(Reply(200, serde_json::to_vec(&Head { layer: head.map(|h| h.0), entries }).unwrap()))
    }

    fn chunks(&self, ns: &str, body: &[u8]) -> Result<Reply, FsError> {
        let text = std::str::from_utf8(body).map_err(|_| FsError::Corrupt("request".into()))?;
        let (layer, rest) = text.split_once('\n').unwrap_or((text, ""));
        let layer = LayerId(layer.to_owned());
        if !self.with_ns(ns, |n| n.recent.contains(&layer))? {
            return Ok(err(403, "layer is not a recent head of this namespace"));
        }
        let allowed = self.chunk_set(ns, &layer)?;
        let mut out = Vec::new();
        for a in addr_lines(rest.as_bytes())? {
            if !allowed.contains(&a) {
                return Ok(err(403, format!("chunk {a} is not in layer {layer}")));
            }
            put_frame(&mut out, &a, &self.cfg.store.get_stored(&a)?);
        }
        Ok(Reply(200, out))
    }

    fn missing(&self, ns: &str, body: &[u8]) -> Result<Reply, FsError> {
        let head = self.head_set(ns)?;
        let addrs = addr_lines(body)?;
        let usable: HashSet<Addr> = self.with_ns(ns, |n| {
            addrs.iter().filter(|a| head.contains(*a) || n.uploaded.contains_key(*a)).cloned().collect()
        })?;
        let mut out = String::new();
        for a in addrs {
            if !usable.contains(&a) || !self.cfg.store.has_chunk(&a) {
                out.push_str(&a);
                out.push('\n');
            }
        }
        Ok(Reply(200, out.into_bytes()))
    }

    fn upload(&self, ns: &str, body: &[u8]) -> Result<Reply, FsError> {
        let frames = read_frames(body)?;
        let addrs: Vec<Addr> = frames.iter().map(|(a, _)| a.clone()).collect();
        let fresh = self.cfg.store.put_stored(frames)?;
        let now = Instant::now();
        self.with_ns(ns, |n| {
            for a in addrs {
                n.uploaded.insert(a, now);
            }
        })?;
        Ok(Reply(200, format!("{{\"stored\":{fresh}}}").into_bytes()))
    }

    fn publish(&self, ns: &str, body: &[u8]) -> Result<Reply, FsError> {
        let req: Publish = serde_json::from_slice(body).map_err(|e| FsError::Corrupt(format!("publish body: {e}")))?;
        for p in req.upserts.iter().map(|e| &e.path).chain(req.deletes.iter()) {
            posix::classify(p)?;
        }
        let head = self.head_set(ns)?;
        let denied = self.with_ns(ns, |n| {
            req.upserts
                .iter()
                .flat_map(|e| e.chunks.iter())
                .find(|c| !head.contains(*c) && !n.uploaded.contains_key(*c))
                .cloned()
        })?;
        if let Some(c) = denied {
            return Ok(err(403, format!("chunk {c} was neither in the head nor uploaded by this namespace")));
        }
        let id = self.cfg.store.publish_tree(ns, req.upserts, &req.deletes, self.cfg.max_tree_bytes)?;
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(self.history_path(ns))?;
        writeln!(f, "{}", id.0)?;
        self.with_ns(ns, |n| {
            n.recent.push_back(id.clone());
            while n.recent.len() > RECENT_HEADS {
                n.recent.pop_front();
            }
        })?;
        Ok(Reply(200, format!("{{\"layer\":\"{}\"}}", id.0).into_bytes()))
    }

    fn connection(&self, conn: TcpStream) -> std::io::Result<()> {
        conn.set_nodelay(true)?;
        conn.set_read_timeout(Some(Duration::from_secs(300)))?;
        let mut writer = conn.try_clone()?;
        let mut reader = BufReader::with_capacity(1 << 20, conn);
        loop {
            let Some((method, path, headers)) = read_head(&mut reader)? else { return Ok(()) };
            let len: usize = headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
            let reply = if len > self.cfg.max_body_bytes {
                err(413, "request body too large")
            } else {
                let mut body = vec![0u8; len];
                reader.read_exact(&mut body)?;
                let token = headers.get("authorization").and_then(|v| v.strip_prefix("Bearer "));
                self.handle(&method, &path, token, &body)
            };
            let reason = if reply.0 == 200 { "OK" } else { "Error" };
            write!(writer, "HTTP/1.1 {} {reason}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n", reply.0, reply.1.len())?;
            writer.write_all(&reply.1)?;
            writer.flush()?;
            if reply.0 == 413 {
                return Ok(());
            }
        }
    }
}

type HeadParts = (String, String, HashMap<String, String>);

fn read_head(r: &mut impl BufRead) -> std::io::Result<Option<HeadParts>> {
    let mut line = String::new();
    if r.read_line(&mut line)? == 0 {
        return Ok(None);
    }
    let mut it = line.split_whitespace();
    let (method, path) = (it.next().unwrap_or("").to_owned(), it.next().unwrap_or("").to_owned());
    let mut headers = HashMap::new();
    let mut total = line.len();
    loop {
        let mut h = String::new();
        let n = r.read_line(&mut h)?;
        total += n;
        if n == 0 || total > MAX_HEADER {
            return Err(std::io::Error::other("bad request head"));
        }
        let h = h.trim_end();
        if h.is_empty() {
            break;
        }
        if let Some((k, v)) = h.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    Ok(Some((method, path, headers)))
}

// ---- client ------------------------------------------------------------------------------------------------------

pub struct Client {
    host: String,
    token: String,
    ns: String,
    conn: Option<BufReader<TcpStream>>,
}

impl Client {
    pub fn new(url: &str, token: &str) -> Result<Client, FsError> {
        let host = url.strip_prefix("http://").ok_or_else(|| FsError::BadLayer("url must start with http://".into()))?;
        let host = host.trim_end_matches('/').to_owned();
        Ok(Client { host, token: token.to_owned(), ns: token_ns(token)?, conn: None })
    }

    fn call(&mut self, method: &str, op: &str, body: &[u8]) -> Result<Vec<u8>, FsError> {
        let mut last = None;
        for _ in 0..3 {
            match self.try_call(method, op, body) {
                Ok(r) => return Ok(r),
                Err(FsError::Io(e)) => {
                    self.conn = None;
                    last = Some(e);
                    std::thread::sleep(Duration::from_millis(200));
                }
                Err(e) => return Err(e),
            }
        }
        Err(FsError::Io(last.unwrap()))
    }

    fn try_call(&mut self, method: &str, op: &str, body: &[u8]) -> Result<Vec<u8>, FsError> {
        if self.conn.is_none() {
            let s = TcpStream::connect(&self.host)?;
            s.set_nodelay(true)?;
            s.set_read_timeout(Some(Duration::from_secs(300)))?;
            self.conn = Some(BufReader::with_capacity(1 << 20, s));
        }
        let conn = self.conn.as_mut().unwrap();
        let head = format!(
            "{method} /v1/ns/{}/{op} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\nContent-Length: {}\r\n\r\n",
            self.ns, self.host, self.token, body.len()
        );
        {
            let w = conn.get_mut();
            w.write_all(head.as_bytes())?;
            w.write_all(body)?;
            w.flush()?;
        }
        let mut status = String::new();
        if conn.read_line(&mut status)? == 0 {
            return Err(FsError::Io(std::io::Error::other("connection closed")));
        }
        let code: u16 = status.split_whitespace().nth(1).and_then(|c| c.parse().ok()).unwrap_or(0);
        let mut len = 0usize;
        loop {
            let mut h = String::new();
            if conn.read_line(&mut h)? == 0 {
                return Err(FsError::Io(std::io::Error::other("connection closed")));
            }
            let h = h.trim_end();
            if h.is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':') {
                if k.eq_ignore_ascii_case("content-length") {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
        }
        let mut body = vec![0u8; len];
        conn.read_exact(&mut body)?;
        match code {
            200 => Ok(body),
            404 => Err(FsError::NotFound(String::from_utf8_lossy(&body).into_owned())),
            409 => Err(FsError::BadLayer(String::from_utf8_lossy(&body).into_owned())),
            _ => Err(FsError::Corrupt(format!("HTTP {code}: {}", String::from_utf8_lossy(&body)))),
        }
    }

    pub fn head(&mut self) -> Result<Head, FsError> {
        let b = self.call("GET", "head", b"")?;
        serde_json::from_slice(&b).map_err(|e| FsError::Corrupt(format!("head: {e}")))
    }
}

/// Fetches a layer's chunks over one connection, checking every chunk against its address.
struct NetFetch {
    client: Client,
    layer: String,
}

impl posix::Fetch for NetFetch {
    fn fetch(&mut self, addrs: &[Addr]) -> Result<HashMap<Addr, Vec<u8>>, FsError> {
        let mut out = HashMap::with_capacity(addrs.len());
        for part in addrs.chunks(4096) {
            let mut req = format!("{}\n", self.layer);
            for a in part {
                req.push_str(a);
                req.push('\n');
            }
            for (a, stored) in read_frames(&self.client.call("POST", "chunks", req.as_bytes())?)? {
                let raw = chunk::decompress(&stored)?;
                if chunk::addr_of(&raw) != a {
                    return Err(FsError::Corrupt(format!("chunk {a} does not match its address")));
                }
                out.insert(a, raw);
            }
        }
        Ok(out)
    }
}

/// What the client remembers between pull and push: the tree it restored and the stats of the files it wrote.
#[derive(Serialize, Deserialize, Default)]
pub struct Index {
    pub layer: Option<String>,
    pub entries: Vec<EntryManifest>,
    pub stats: BTreeMap<String, FileStat>,
}

#[derive(Debug, Default)]
pub struct Report {
    pub layer: Option<String>,
    pub files: usize,
    pub bytes: u64,
    pub upserts: usize,
    pub deletes: usize,
    pub uploaded_chunks: usize,
    pub uploaded_bytes: u64,
    pub skipped: u64,
}

pub struct PullOptions {
    pub root: PathBuf,
    pub index: PathBuf,
    pub materialize: MaterializeOptions,
    /// Restore nothing if the head's tree is larger than this.
    pub max_bytes: u64,
}

/// Restore the namespace head under `root` and write the index.
pub fn pull(url: &str, token: &str, opts: &PullOptions) -> Result<Report, FsError> {
    let mut client = Client::new(url, token)?;
    let head = client.head()?;
    let bytes: u64 = head.entries.iter().map(|e| e.size).sum();
    let mut report = Report { layer: head.layer.clone(), bytes, ..Report::default() };
    let mut index = Index::default();
    if let Some(layer) = head.layer.clone() {
        if bytes > opts.max_bytes {
            return Err(FsError::BadLayer(format!("head is {bytes} bytes, over the {}-byte restore limit", opts.max_bytes)));
        }
        std::fs::create_dir_all(&opts.root)?;
        let stats = posix::materialize(&head.entries, &opts.root, &opts.materialize, || {
            Ok(NetFetch { client: Client::new(url, token)?, layer: layer.clone() })
        })?;
        report.files = stats.len();
        index = Index { layer: Some(layer), entries: head.entries, stats };
    }
    write_index(&opts.index, &index)?;
    Ok(report)
}

pub fn write_index(path: &Path, index: &Index) -> Result<(), FsError> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(index).unwrap())?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

pub struct PushOptions {
    pub root: PathBuf,
    pub index: PathBuf,
    pub prefixes: Vec<String>,
    pub jobs: usize,
    /// Upload nothing (and publish nothing) if the new chunks exceed this many bytes.
    pub max_upload_bytes: u64,
}

/// Publish what changed under the prefixes since the pull: changed and new files as upserts, removed paths as
/// deletes, uploading only chunks the namespace cannot already use.
pub fn push(url: &str, token: &str, opts: &PushOptions) -> Result<Report, FsError> {
    let index: Index = match std::fs::read(&opts.index) {
        Ok(b) => serde_json::from_slice(&b).map_err(|e| FsError::Corrupt(format!("index: {e}")))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Index::default(),
        Err(e) => return Err(e.into()),
    };
    let (desired, sources, stats, skipped) = posix::scan(&opts.root, &opts.prefixes, &index.entries, &index.stats, opts.jobs)?;
    let (upserts, deletes) = posix::diff(&desired, &index.entries, &opts.prefixes);
    let mut report = Report { upserts: upserts.len(), deletes: deletes.len(), skipped, ..Report::default() };
    // After a successful push the disk matches the old index outside the prefixes and the scan inside them; the
    // next push diffs against that, so it sends only what changed since this one.
    let inside = |path: &str| posix::classify(path).is_ok_and(|(_, p)| opts.prefixes.iter().any(|pre| posix::under(pre, p)));
    let local = |layer: Option<String>| Index {
        layer,
        entries: index.entries.iter().filter(|e| !inside(&e.path)).cloned().chain(desired.iter().cloned()).collect(),
        stats: index.stats.iter().filter(|(p, _)| !inside(p)).map(|(p, s)| (p.clone(), *s)).chain(stats.clone()).collect(),
    };
    if upserts.is_empty() && deletes.is_empty() {
        write_index(&opts.index, &local(index.layer.clone()))?;
        report.layer = index.layer.clone();
        return Ok(report);
    }
    let mut want: Vec<Addr> = upserts.iter().flat_map(|e| e.chunks.iter().cloned()).collect();
    want.sort();
    want.dedup();
    let mut client = Client::new(url, token)?;
    let mut missing = Vec::new();
    for part in want.chunks(50_000) {
        missing.extend(addr_lines(&client.call("POST", "missing", (part.join("\n") + "\n").as_bytes())?)?);
    }
    let mut sized = Vec::with_capacity(missing.len());
    for a in missing {
        let src = sources.get(&a).ok_or_else(|| FsError::NotFound(format!("no local source for chunk {a}")))?;
        let len = match src {
            posix::Source::File(_, _, l) => *l as u64,
            posix::Source::Inline(b) => b.len() as u64,
        };
        sized.push((a, src.clone(), len));
    }
    let total: u64 = sized.iter().map(|s| s.2).sum();
    if total > opts.max_upload_bytes {
        return Err(FsError::BadLayer(format!("{total} new bytes exceed the {}-byte upload limit", opts.max_upload_bytes)));
    }
    let jobs = opts.jobs.max(1);
    let results: Vec<Result<(), FsError>> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..jobs)
            .map(|w| {
                let part: Vec<&(Addr, posix::Source, u64)> = sized.iter().skip(w).step_by(jobs).collect();
                s.spawn(move || -> Result<(), FsError> {
                    if part.is_empty() {
                        return Ok(());
                    }
                    let mut c = Client::new(url, token)?;
                    let mut body = Vec::new();
                    for (a, src, _) in part {
                        put_frame(&mut body, a, &chunk::compress(&src.read()?)?);
                        if body.len() > 32 << 20 {
                            c.call("POST", "upload", &std::mem::take(&mut body))?;
                        }
                    }
                    if !body.is_empty() {
                        c.call("POST", "upload", &body)?;
                    }
                    Ok(())
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    for r in results {
        r?;
    }
    report.uploaded_chunks = sized.len();
    report.uploaded_bytes = total;
    let body = serde_json::to_vec(&Publish { upserts, deletes }).unwrap();
    let reply: serde_json::Value = serde_json::from_slice(&client.call("POST", "publish", &body)?)
        .map_err(|e| FsError::Corrupt(format!("publish reply: {e}")))?;
    report.layer = reply["layer"].as_str().map(str::to_owned);
    write_index(&opts.index, &local(report.layer.clone()))?;
    Ok(report)
}
