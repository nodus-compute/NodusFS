// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The service seam (docs/nodusfs.md §7): `nodusfsd` serves the store over a
//! UDS with a line-delimited JSON protocol — the same shape as the engine's
//! versioned sidecar contract — and `NodusFsClient` is the engine-side shim.
//! Payloads travel hex-encoded (v0: dependency-free; base64 is a v1 note).

use crate::chunk::{hex, unhex};
use crate::store::{open_session_on, NodusStore};
use crate::{AgentFs, AgentView, FsError, LayerId, StoreConfig};
use serde_json::json;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub struct NodusFsServer {
    store: Arc<NodusStore>,
    sessions: Mutex<HashMap<u64, crate::session::Session>>,
    next: AtomicU64,
}

impl NodusFsServer {
    pub fn new(cfg: StoreConfig) -> Result<Arc<NodusFsServer>, FsError> {
        Ok(Arc::new(NodusFsServer {
            store: NodusStore::open(cfg)?,
            sessions: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
        }))
    }

    pub fn store(&self) -> &Arc<NodusStore> {
        &self.store
    }

    /// Serve until the listener fails. One thread per connection.
    pub fn serve(self: &Arc<Self>, socket_path: &Path) -> std::io::Result<()> {
        if let Some(parent) = socket_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let _ = std::fs::remove_file(socket_path);
        let listener = std::os::unix::net::UnixListener::bind(socket_path)?;
        eprintln!("nodusfsd: listening on {}", socket_path.display());
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let server = self.clone();
            std::thread::spawn(move || {
                let (mut reader, mut writer) = (BufReader::new(stream.try_clone().unwrap()), stream);
                let mut line = String::new();
                while let Ok(n) = reader.read_line(&mut line) {
                    if n == 0 {
                        break;
                    }
                    let reply = server.handle_line(line.trim());
                    let _ = writer.write_all(reply.as_bytes());
                    let _ = writer.write_all(b"\n");
                    let _ = writer.flush();
                    line.clear();
                }
            });
        }
        Ok(())
    }

    fn handle_line(self: &Arc<Self>, line: &str) -> String {
        let req: serde_json::Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => return json!({"ok": false, "error": format!("bad request: {e}")}).to_string(),
        };
        let id = req.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
        let op = req.get("op").and_then(|v| v.as_str()).unwrap_or("");
        let reply = self.dispatch(op, &req);
        let mut out = reply;
        out["id"] = json!(id);
        out.to_string()
    }

    fn dispatch(self: &Arc<Self>, op: &str, req: &serde_json::Value) -> serde_json::Value {
        match op {
            "swarm_open" => {
                let ns = req.get("ns").and_then(|v| v.as_str()).unwrap_or("");
                let head = crate::store::NodusStore::swarm_head(&self.store, ns).ok().flatten();
                match open_session_on(&self.store, head) {
                    Ok(mut s) => {
                        s.swarm_ns = if ns.is_empty() { None } else { Some(ns.to_string()) };
                        let sid = self.next.fetch_add(1, Ordering::Relaxed);
                        let journal_id = s.session_id().to_string();
                        self.sessions.lock().unwrap().insert(sid, s);
                        json!({"ok": true, "session": sid, "journal_id": journal_id})
                    }
                    Err(e) => json!({"ok": false, "error": e.to_string()}),
                }
            }
            "try_claim" => {
                let sid = req.get("session").and_then(|v| v.as_u64()).unwrap_or(0);
                let from = req.get("from").and_then(|v| v.as_str()).unwrap_or("");
                let to = req.get("to").and_then(|v| v.as_str()).unwrap_or("");
                let mut sessions = self.sessions.lock().unwrap();
                match sessions.get_mut(&sid) {
                    Some(s) => match crate::SwarmView::try_claim(s, from, to) {
                        Ok(claimed) => json!({"ok": true, "claimed": claimed}),
                        Err(e) => json!({"ok": false, "error": e.to_string()}),
                    },
                    None => json!({"ok": false, "error": "unknown session"}),
                }
            }
            "commit_to_swarm" => {
                let sid = req.get("session").and_then(|v| v.as_u64()).unwrap_or(0);
                let mut sessions = self.sessions.lock().unwrap();
                match sessions.get_mut(&sid) {
                    Some(s) => match crate::SwarmView::commit_to_swarm(s) {
                        Ok(id) => json!({"ok": true, "layer": id.0}),
                        Err(e) => json!({"ok": false, "error": e.to_string()}),
                    },
                    None => json!({"ok": false, "error": "unknown session"}),
                }
            }
            "swarm_wait" => {
                let after = req.get("after").and_then(|v| v.as_u64()).unwrap_or(0);
                let ms = req.get("timeout_ms").and_then(|v| v.as_u64()).unwrap_or(5000);
                json!({"ok": true, "generation": self.store.swarm_wait(after, std::time::Duration::from_millis(ms))})
            }
            "seal" => {
                let root = req.get("root").and_then(|v| v.as_str()).unwrap_or("");
                match self.store.seal_snapshot(Path::new(root)) {
                    Ok(id) => json!({"ok": true, "layer": id.0}),
                    Err(e) => json!({"ok": false, "error": e.to_string()}),
                }
            }
            "open" => {
                let base = req.get("base").and_then(|v| v.as_str()).map(LayerId::new);
                match open_session_on(&self.store, base) {
                    Ok(s) => {
                        let sid = self.next.fetch_add(1, Ordering::Relaxed);
                        let journal_id = s.session_id().to_string();
                        self.sessions.lock().unwrap().insert(sid, s);
                        json!({"ok": true, "session": sid, "journal_id": journal_id})
                    }
                    Err(e) => json!({"ok": false, "error": e.to_string()}),
                }
            }
            "read" | "write" | "append" | "delete" | "stat" | "list" | "commit" | "stats" | "drop" => {
                let sid = req.get("session").and_then(|v| v.as_u64()).unwrap_or(0);
                let mut sessions = self.sessions.lock().unwrap();
                if op == "drop" {
                    if sessions.remove(&sid).is_some() {
                        json!({"ok": true})
                    } else {
                        json!({"ok": false, "error": "unknown session"})
                    }
                } else if let Some(s) = sessions.get_mut(&sid) {
                    match op {
                        "read" => match s.read(path_of(req)) {
                            Ok(data) => json!({"ok": true, "data": hex(&data)}),
                            Err(e) => json!({"ok": false, "error": e.to_string()}),
                        },
                        "write" => {
                            let data = req.get("data").and_then(|v| v.as_str()).unwrap_or("");
                            match unhex(data) {
                                Some(bytes) => match s.write(path_of(req), &bytes) {
                                    Ok(()) => json!({"ok": true}),
                                    Err(e) => json!({"ok": false, "error": e.to_string()}),
                                },
                                None => json!({"ok": false, "error": "bad hex data"}),
                            }
                        }
                        "append" => {
                            let data = req.get("data").and_then(|v| v.as_str()).unwrap_or("");
                            match unhex(data) {
                                Some(bytes) => match s.append(path_of(req), &bytes) {
                                    Ok(()) => json!({"ok": true}),
                                    Err(e) => json!({"ok": false, "error": e.to_string()}),
                                },
                                None => json!({"ok": false, "error": "bad hex data"}),
                            }
                        }
                        "delete" => match s.delete(path_of(req)) {
                            Ok(()) => json!({"ok": true}),
                            Err(e) => json!({"ok": false, "error": e.to_string()}),
                        },
                        "stat" => match s.stat(path_of(req)) {
                            Some(st) => json!({"ok": true, "stat": st}),
                            None => json!({"ok": false, "error": "not found"}),
                        },
                        "list" => json!({"ok": true, "paths": s.list(prefix_of(req))}),
                        "commit" => match s.commit() {
                            Ok(id) => json!({"ok": true, "layer": id.0}),
                            Err(e) => json!({"ok": false, "error": e.to_string()}),
                        },
                        "stats" => json!({"ok": true, "view": s.stats()}),
                        _ => json!({"ok": false, "error": "unreachable"}),
                    }
                } else {
                    json!({"ok": false, "error": "unknown session"})
                }
            }
            "store_stats" => json!({"ok": true, "store": self.store.stats()}),
            _ => json!({"ok": false, "error": format!("unknown op {op}")}),
        }
    }
}

fn path_of(req: &serde_json::Value) -> &str {
    req.get("path").and_then(|v| v.as_str()).unwrap_or("")
}

fn prefix_of(req: &serde_json::Value) -> &str {
    req.get("prefix").and_then(|v| v.as_str()).unwrap_or("")
}

impl LayerId {
    pub fn new(s: impl Into<String>) -> LayerId {
        LayerId(s.into())
    }
}

/// The engine-side client shim: same call shapes as `AgentView`, over UDS.
pub struct NodusFsClient {
    stream: UnixStream,
    next_id: u64,
}

impl NodusFsClient {
    pub fn connect(socket_path: &Path) -> std::io::Result<NodusFsClient> {
        Ok(NodusFsClient { stream: UnixStream::connect(socket_path)?, next_id: 1 })
    }

    fn call(&mut self, mut req: serde_json::Value) -> Result<serde_json::Value, FsError> {
        self.next_id += 1;
        req["id"] = json!(self.next_id);
        let line = serde_json::to_string(&req).map_err(|e| FsError::Corrupt(e.to_string()))?;
        self.stream.write_all(line.as_bytes())?;
        self.stream.write_all(b"\n")?;
        self.stream.flush()?;
        let mut reader = BufReader::new(self.stream.try_clone()?);
        let mut reply = String::new();
        reader.read_line(&mut reply)?;
        let v: serde_json::Value = serde_json::from_str(reply.trim())
            .map_err(|e| FsError::Corrupt(format!("bad reply: {e}")))?;
        if v.get("ok").and_then(|x| x.as_bool()).unwrap_or(false) {
            Ok(v)
        } else {
            Err(FsError::NotFound(v["error"].as_str().unwrap_or("error").to_string()))
        }
    }

    pub fn seal(&mut self, root: &Path) -> Result<LayerId, FsError> {
        let v = self.call(json!({"op": "seal", "root": root.display().to_string()}))?;
        Ok(LayerId(v["layer"].as_str().unwrap_or("").to_string()))
    }

    pub fn open_session(&mut self, base: Option<&LayerId>) -> Result<u64, FsError> {
        let mut r = json!({"op": "open"});
        if let Some(b) = base {
            r["base"] = json!(b.0);
        }
        let v = self.call(r)?;
        Ok(v["session"].as_u64().unwrap_or(0))
    }

    pub fn read(&mut self, session: u64, path: &str) -> Result<Vec<u8>, FsError> {
        let v = self.call(json!({"op": "read", "session": session, "path": path}))?;
        unhex(v["data"].as_str().unwrap_or("")).ok_or_else(|| FsError::Corrupt("bad hex".into()))
    }

    pub fn write(&mut self, session: u64, path: &str, data: &[u8]) -> Result<(), FsError> {
        self.call(json!({"op": "write", "session": session, "path": path, "data": hex(data)}))?;
        Ok(())
    }

    pub fn append(&mut self, session: u64, path: &str, data: &[u8]) -> Result<(), FsError> {
        self.call(json!({"op": "append", "session": session, "path": path, "data": hex(data)}))?;
        Ok(())
    }

    pub fn commit(&mut self, session: u64) -> Result<LayerId, FsError> {
        let v = self.call(json!({"op": "commit", "session": session}))?;
        Ok(LayerId(v["layer"].as_str().unwrap_or("").to_string()))
    }

    pub fn drop_session(&mut self, session: u64) -> Result<(), FsError> {
        self.call(json!({"op": "drop", "session": session}))?;
        Ok(())
    }

    pub fn store_stats(&mut self) -> Result<crate::StoreStats, FsError> {
        let v = self.call(json!({"op": "store_stats"}))?;
        serde_json::from_value(v["store"].clone()).map_err(|e| FsError::Corrupt(e.to_string()))
    }
}

/// Spawn `nodusfsd` in-process for tests/benches that want the wire path
/// without a separate process. Returns the socket path.
pub fn spawn_inprocess_server(cfg: StoreConfig, socket_path: PathBuf) -> Result<Arc<NodusFsServer>, FsError> {
    let server = NodusFsServer::new(cfg)?;
    let s = server.clone();
    let sp = socket_path.clone();
    std::thread::spawn(move || {
        let _ = s.serve(&sp);
    });
    // Wait for the socket to appear.
    for _ in 0..100 {
        if socket_path.exists() {
            return Ok(server);
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    Err(FsError::Corrupt("nodusfsd socket never appeared".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StoreConfig;

    #[test]
    fn client_shim_roundtrips_over_the_socket() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("nodusfs.sock");
        let mut cfg = StoreConfig::new(dir.path().join("state"));
        cfg.use_pack = false;
        let _server = spawn_inprocess_server(cfg, sock.clone()).unwrap();
        let mut c = NodusFsClient::connect(&sock).unwrap();
        // Seed a tree and seal it through the wire.
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("a.txt"), b"hello wire").unwrap();
        let layer = c.seal(&tree).unwrap();
        let sid = c.open_session(Some(&layer)).unwrap();
        assert_eq!(c.read(sid, "a.txt").unwrap(), b"hello wire");
        c.write(sid, "b.txt", b"client write").unwrap();
        assert_eq!(c.read(sid, "b.txt").unwrap(), b"client write");
        let stats = c.store_stats().unwrap();
        assert!(stats.chunks >= 2);
        c.drop_session(sid).unwrap();
    }
}
