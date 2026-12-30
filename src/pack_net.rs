// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

#![forbid(unsafe_code)]

//! HTTP/1.1 Keep-Alive `Range` (`206 Partial Content`) sleep-pack server and
//! L1 -> L2 -> L3 tiered Hot-Slab + lazy cold-chunk hydrator.

use crate::pack::{
    decompress_and_verify_cold_chunk, sha256_bytes, BlockPlacement, ColdChunkRecord,
    FencedPackHead, FencedPackRegistry, HydratedHotSlab, PackFooter, FOOTER_LEN, PAGE_SIZE,
};
use crate::{chunk, FsError};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MAX_HTTP_HEADER_BYTES: usize = 32 * 1024;
const MAX_POST_BODY_BYTES: usize = 64 * 1024;
const STREAM_BUF_BYTES: usize = 256 * 1024;

// ---- Wire payloads & metrics -----------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitHeadRequest {
    pub seq: u64,
    pub lease_id: String,
    pub pack_sha256: String,
    pub hot_slab_end: u64,
}

#[derive(Debug, Default)]
pub struct PackServerMetrics {
    pub head_requests: AtomicU64,
    pub range_gets: AtomicU64,
    pub full_gets: AtomicU64,
    pub fenced_commits_ok: AtomicU64,
    pub fenced_commits_conflict: AtomicU64,
    pub connections_accepted: AtomicU64,
    pub keepalive_reused_requests: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WakeTier {
    L1Local,
    L2LanPeer,
    L3Fallback,
}

impl WakeTier {
    pub fn as_str(self) -> &'static str {
        match self {
            WakeTier::L1Local => "L1",
            WakeTier::L2LanPeer => "L2",
            WakeTier::L3Fallback => "L3",
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SessionHydrationStats {
    pub wake_http_range_gets: u64,
    pub wake_bytes_transferred: u64,
    pub zero_page_hits: u64,
    pub hot_slab_hits: u64,
    pub l1_cold_hits: u64,
    pub l2_cold_fetches: u64,
    pub l3_cold_fetches: u64,
    pub l2_failovers: u64,
}

// ---- HTTP/1.1 Keep-Alive Range Server --------------------------------------

pub struct PackRangeServer {
    packs_dir: PathBuf,
    registry: Arc<FencedPackRegistry>,
    pub metrics: PackServerMetrics,
}

pub struct PackRangeServerHandle {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    server: Arc<PackRangeServer>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl PackRangeServerHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn server(&self) -> &Arc<PackRangeServer> {
        &self.server
    }

    pub fn shutdown(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
    }
}

impl Drop for PackRangeServerHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ByteRangeSpec {
    Inclusive(u64, u64),
    From(u64),
    Suffix(u64),
}

fn parse_range_header(value: &str) -> Option<ByteRangeSpec> {
    let rest = value.trim().strip_prefix("bytes=")?;
    if rest.contains(',') {
        return None;
    }
    let (left, right) = rest.split_once('-')?;
    let left = left.trim();
    let right = right.trim();
    if left.is_empty() {
        let suffix: u64 = right.parse().ok()?;
        Some(ByteRangeSpec::Suffix(suffix))
    } else if right.is_empty() {
        let start: u64 = left.parse().ok()?;
        Some(ByteRangeSpec::From(start))
    } else {
        let start: u64 = left.parse().ok()?;
        let end: u64 = right.parse().ok()?;
        Some(ByteRangeSpec::Inclusive(start, end))
    }
}

fn resolve_byte_range(spec: ByteRangeSpec, total: u64) -> Option<(u64, u64)> {
    if total == 0 {
        return None;
    }
    match spec {
        ByteRangeSpec::Inclusive(start, end) => {
            if start <= end && end < total {
                Some((start, end))
            } else {
                None
            }
        }
        ByteRangeSpec::From(start) => {
            if start < total {
                Some((start, total - 1))
            } else {
                None
            }
        }
        ByteRangeSpec::Suffix(len) => {
            if len == 0 || len > total {
                None
            } else {
                Some((total - len, total - 1))
            }
        }
    }
}

fn parse_pack_route(path: &str) -> Option<&str> {
    let name = path.strip_prefix("/packs/")?;
    let sha = name.strip_suffix(".pack")?;
    if FencedPackRegistry::valid_pack_sha256(sha) {
        Some(sha)
    } else {
        None
    }
}

fn parse_head_route(path: &str) -> Option<&str> {
    let id = path.strip_prefix("/heads/")?;
    if FencedPackRegistry::valid_sandbox_id(id) {
        Some(id)
    } else {
        None
    }
}

impl PackRangeServer {
    pub fn new(packs_dir: impl Into<PathBuf>, registry: Arc<FencedPackRegistry>) -> Arc<Self> {
        Arc::new(PackRangeServer {
            packs_dir: packs_dir.into(),
            registry,
            metrics: PackServerMetrics::default(),
        })
    }

    pub fn serve(self: &Arc<Self>, listen: &str) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.packs_dir)?;
        let listener = TcpListener::bind(listen)?;
        let stop = Arc::new(AtomicBool::new(false));
        self.accept_loop(listener, stop)
    }

    pub fn spawn(self: &Arc<Self>, listen: &str) -> std::io::Result<PackRangeServerHandle> {
        std::fs::create_dir_all(&self.packs_dir)?;
        let listener = TcpListener::bind(listen)?;
        let addr = listener.local_addr()?;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = stop.clone();
        let me = self.clone();
        let join = std::thread::spawn(move || {
            let _ = me.accept_loop(listener, stop_bg);
        });
        Ok(PackRangeServerHandle {
            addr,
            stop,
            server: self.clone(),
            join: Some(join),
        })
    }

    fn accept_loop(
        self: &Arc<Self>,
        listener: TcpListener,
        stop: Arc<AtomicBool>,
    ) -> std::io::Result<()> {
        for incoming in listener.incoming() {
            if stop.load(Ordering::SeqCst) {
                break;
            }
            let Ok(stream) = incoming else {
                continue;
            };
            if stop.load(Ordering::SeqCst) {
                break;
            }
            self.metrics.connections_accepted.fetch_add(1, Ordering::Relaxed);
            let me = self.clone();
            let stop_conn = stop.clone();
            std::thread::spawn(move || {
                let _ = me.handle_connection(stream, &stop_conn);
            });
        }
        Ok(())
    }

    fn pack_file_path(&self, sha256: &str) -> PathBuf {
        self.packs_dir.join(format!("{sha256}.pack"))
    }

    fn handle_connection(&self, stream: TcpStream, stop: &AtomicBool) -> std::io::Result<()> {
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_secs(60)))?;
        stream.set_write_timeout(Some(Duration::from_secs(60)))?;
        let mut writer = stream.try_clone()?;
        let mut reader = BufReader::with_capacity(64 * 1024, stream);
        let mut req_idx = 0u64;

        while !stop.load(Ordering::SeqCst) {
            let Some((method, path, headers)) = read_http_head(&mut reader)? else {
                return Ok(());
            };
            if req_idx > 0 {
                self.metrics
                    .keepalive_reused_requests
                    .fetch_add(1, Ordering::Relaxed);
            }
            req_idx += 1;

            let want_close = headers
                .get("connection")
                .is_some_and(|v| v.eq_ignore_ascii_case("close"));
            let conn_hdr = if want_close { "close" } else { "keep-alive" };

            let content_len: usize = headers
                .get("content-length")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            if content_len > MAX_POST_BODY_BYTES {
                write_json_reply(
                    &mut writer,
                    413,
                    "Payload Too Large",
                    "close",
                    b"{\"error\":\"body too large\"}",
                    method == "HEAD",
                )?;
                return Ok(());
            }
            let mut body = vec![0u8; content_len];
            if content_len > 0 {
                reader.read_exact(&mut body)?;
            }

            let is_head = method == "HEAD";
            if path == "/healthz" && (method == "GET" || is_head) {
                write_raw_reply(&mut writer, 200, "OK", conn_hdr, "text/plain", &[], b"ok\n", is_head)?;
            } else if let Some(sha) = parse_pack_route(&path) {
                self.serve_pack_request(&mut writer, &method, sha, &headers, conn_hdr)?;
            } else if let Some(sandbox_id) = parse_head_route(&path) {
                self.serve_head_request(&mut writer, &method, sandbox_id, &body, conn_hdr, is_head)?;
            } else {
                write_json_reply(
                    &mut writer,
                    404,
                    "Not Found",
                    conn_hdr,
                    b"{\"error\":\"not found\"}",
                    is_head,
                )?;
            }

            writer.flush()?;
            if want_close {
                return Ok(());
            }
        }
        Ok(())
    }

    fn serve_pack_request(
        &self,
        writer: &mut TcpStream,
        method: &str,
        sha: &str,
        headers: &HashMap<String, String>,
        conn_hdr: &str,
    ) -> std::io::Result<()> {
        let is_head = method == "HEAD";
        let pack_path = self.pack_file_path(sha);
        let mut file = match std::fs::File::open(&pack_path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return write_json_reply(
                    writer,
                    404,
                    "Not Found",
                    conn_hdr,
                    b"{\"error\":\"pack not found\"}",
                    is_head,
                );
            }
            Err(e) => return Err(e),
        };
        let total = file.metadata()?.len();

        match method {
            "HEAD" => {
                self.metrics.head_requests.fetch_add(1, Ordering::Relaxed);
                write!(
                    writer,
                    "HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Type: application/octet-stream\r\nContent-Length: {total}\r\nConnection: {conn_hdr}\r\n\r\n"
                )
            }
            "GET" => {
                if let Some(range_val) = headers.get("range") {
                    let Some(spec) = parse_range_header(range_val) else {
                        return write_416(writer, total, conn_hdr);
                    };
                    let Some((start, end)) = resolve_byte_range(spec, total) else {
                        return write_416(writer, total, conn_hdr);
                    };
                    self.metrics.range_gets.fetch_add(1, Ordering::Relaxed);
                    let slice_len = end - start + 1;
                    write!(
                        writer,
                        "HTTP/1.1 206 Partial Content\r\nAccept-Ranges: bytes\r\nContent-Type: application/octet-stream\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {slice_len}\r\nConnection: {conn_hdr}\r\n\r\n"
                    )?;
                    stream_file_range(&mut file, writer, start, slice_len)
                } else {
                    self.metrics.full_gets.fetch_add(1, Ordering::Relaxed);
                    write!(
                        writer,
                        "HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Type: application/octet-stream\r\nContent-Length: {total}\r\nConnection: {conn_hdr}\r\n\r\n"
                    )?;
                    stream_file_range(&mut file, writer, 0, total)
                }
            }
            _ => write_json_reply(
                writer,
                405,
                "Method Not Allowed",
                conn_hdr,
                b"{\"error\":\"method not allowed\"}",
                is_head,
            ),
        }
    }

    fn serve_head_request(
        &self,
        writer: &mut TcpStream,
        method: &str,
        sandbox_id: &str,
        body: &[u8],
        conn_hdr: &str,
        is_head: bool,
    ) -> std::io::Result<()> {
        match method {
            "GET" => match self.registry.get_head(sandbox_id) {
                Some(head) => {
                    let payload = serde_json::to_vec(&head).unwrap_or_default();
                    write_json_reply(writer, 200, "OK", conn_hdr, &payload, false)
                }
                None => write_json_reply(
                    writer,
                    404,
                    "Not Found",
                    conn_hdr,
                    b"{\"error\":\"sandbox head not found\"}",
                    false,
                ),
            },
            "POST" => {
                let req: CommitHeadRequest = match serde_json::from_slice(body) {
                    Ok(r) => r,
                    Err(e) => {
                        let msg = serde_json::to_vec(&serde_json::json!({
                            "error": format!("invalid json: {e}")
                        }))
                        .unwrap_or_default();
                        return write_json_reply(writer, 400, "Bad Request", conn_hdr, &msg, false);
                    }
                };
                match self.registry.commit_pack_head(
                    sandbox_id,
                    req.seq,
                    &req.lease_id,
                    &req.pack_sha256,
                    req.hot_slab_end,
                ) {
                    Ok(head) => {
                        self.metrics.fenced_commits_ok.fetch_add(1, Ordering::Relaxed);
                        let payload = serde_json::to_vec(&head).unwrap_or_default();
                        write_json_reply(writer, 200, "OK", conn_hdr, &payload, false)
                    }
                    Err(FsError::BadLayer(m)) => {
                        self.metrics
                            .fenced_commits_conflict
                            .fetch_add(1, Ordering::Relaxed);
                        let payload = serde_json::to_vec(&serde_json::json!({ "error": m }))
                            .unwrap_or_default();
                        write_json_reply(writer, 409, "Conflict", conn_hdr, &payload, false)
                    }
                    Err(e) => {
                        let payload =
                            serde_json::to_vec(&serde_json::json!({ "error": e.to_string() }))
                                .unwrap_or_default();
                        write_json_reply(writer, 500, "Internal Server Error", conn_hdr, &payload, false)
                    }
                }
            }
            _ => write_json_reply(
                writer,
                405,
                "Method Not Allowed",
                conn_hdr,
                b"{\"error\":\"method not allowed\"}",
                is_head,
            ),
        }
    }
}

fn stream_file_range(
    file: &mut std::fs::File,
    writer: &mut TcpStream,
    start: u64,
    mut remaining: u64,
) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(start))?;
    let mut buf = [0u8; STREAM_BUF_BYTES];
    while remaining > 0 {
        let want = (remaining.min(buf.len() as u64)) as usize;
        file.read_exact(&mut buf[..want])?;
        writer.write_all(&buf[..want])?;
        remaining -= want as u64;
    }
    Ok(())
}

fn write_416(writer: &mut TcpStream, total: u64, conn_hdr: &str) -> std::io::Result<()> {
    let body = b"{\"error\":\"range not satisfiable\"}";
    write!(
        writer,
        "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{total}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: {conn_hdr}\r\n\r\n",
        body.len()
    )?;
    writer.write_all(body)
}

fn write_json_reply(
    writer: &mut TcpStream,
    code: u16,
    reason: &str,
    conn_hdr: &str,
    body: &[u8],
    omit_body: bool,
) -> std::io::Result<()> {
    write_raw_reply(writer, code, reason, conn_hdr, "application/json", &[], body, omit_body)
}

#[allow(clippy::too_many_arguments)]
fn write_raw_reply(
    writer: &mut TcpStream,
    code: u16,
    reason: &str,
    conn_hdr: &str,
    content_type: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
    omit_body: bool,
) -> std::io::Result<()> {
    write!(
        writer,
        "HTTP/1.1 {code} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: {conn_hdr}\r\n",
        body.len()
    )?;
    for (k, v) in extra_headers {
        write!(writer, "{k}: {v}\r\n")?;
    }
    write!(writer, "\r\n")?;
    if omit_body {
        Ok(())
    } else {
        writer.write_all(body)
    }
}

type ParsedHead = (String, String, HashMap<String, String>);

fn read_http_head(reader: &mut impl BufRead) -> std::io::Result<Option<ParsedHead>> {
    let mut first = String::new();
    let n = reader.read_line(&mut first)?;
    if n == 0 {
        return Ok(None);
    }
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let path = parts.next().unwrap_or("").to_owned();
    if method.is_empty() || path.is_empty() {
        return Err(std::io::Error::other("malformed http request line"));
    }

    let mut headers = HashMap::new();
    let mut total = first.len();
    loop {
        let mut line = String::new();
        let read = reader.read_line(&mut line)?;
        if read == 0 {
            return Err(std::io::Error::other("unexpected eof in http headers"));
        }
        total += read;
        if total > MAX_HTTP_HEADER_BYTES {
            return Err(std::io::Error::other("http headers exceed limit"));
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    Ok(Some((method, path, headers)))
}

// ---- HTTP/1.1 Keep-Alive Range Client --------------------------------------

pub struct HttpResponse {
    pub status: u16,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

pub struct KeepAliveRangeClient {
    host: String,
    prefix_path: String,
    conn: Option<BufReader<TcpStream>>,
}

impl KeepAliveRangeClient {
    pub fn new(base_url: &str) -> Result<Self, FsError> {
        let rest = base_url
            .strip_prefix("http://")
            .ok_or_else(|| FsError::BadLayer(format!("url must start with http://: {base_url}")))?;
        let rest = rest.trim_end_matches('/');
        let (host, prefix_path) = match rest.split_once('/') {
            Some((h, p)) => (h.to_owned(), format!("/{}", p.trim_matches('/'))),
            None => (rest.to_owned(), String::new()),
        };
        if host.is_empty() {
            return Err(FsError::BadLayer("empty host in http url".into()));
        }
        Ok(KeepAliveRangeClient {
            host,
            prefix_path,
            conn: None,
        })
    }

    fn full_path(&self, rel: &str) -> String {
        if self.prefix_path.is_empty() {
            rel.to_owned()
        } else {
            format!("{}{}", self.prefix_path, rel)
        }
    }

    pub fn request(
        &mut self,
        method: &str,
        rel_path: &str,
        extra_headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<HttpResponse, FsError> {
        // Attempt once on an existing Keep-Alive socket, and reconnect once if the peer closed idle socket.
        for attempt in 0..2 {
            match self.try_request(method, rel_path, extra_headers, body) {
                Ok(resp) => return Ok(resp),
                Err(FsError::Io(e)) => {
                    self.conn = None;
                    if attempt == 1 {
                        return Err(FsError::Io(e));
                    }
                }
                Err(other) => {
                    self.conn = None;
                    return Err(other);
                }
            }
        }
        unreachable!()
    }

    fn try_request(
        &mut self,
        method: &str,
        rel_path: &str,
        extra_headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<HttpResponse, FsError> {
        if self.conn.is_none() {
            let addr: SocketAddr = self
                .host
                .parse()
                .map_err(|_| FsError::Io(std::io::Error::other(format!("bad socket addr {}", self.host))))?;
            let stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))?;
            stream.set_nodelay(true)?;
            stream.set_read_timeout(Some(Duration::from_secs(15)))?;
            stream.set_write_timeout(Some(Duration::from_secs(15)))?;
            self.conn = Some(BufReader::with_capacity(256 * 1024, stream));
        }

        let path = self.full_path(rel_path);
        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\nContent-Length: {}\r\n",
            self.host,
            body.len()
        );
        for (k, v) in extra_headers {
            req.push_str(k);
            req.push_str(": ");
            req.push_str(v);
            req.push_str("\r\n");
        }
        req.push_str("\r\n");

        let conn = self.conn.as_mut().unwrap();
        {
            let w = conn.get_mut();
            w.write_all(req.as_bytes())?;
            if !body.is_empty() {
                w.write_all(body)?;
            }
            w.flush()?;
        }

        let mut status_line = String::new();
        if conn.read_line(&mut status_line)? == 0 {
            return Err(FsError::Io(std::io::Error::other("server closed keep-alive socket")));
        }
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| FsError::Corrupt(format!("bad http status line {status_line:?}")))?;

        let mut headers = HashMap::new();
        loop {
            let mut line = String::new();
            if conn.read_line(&mut line)? == 0 {
                return Err(FsError::Io(std::io::Error::other("eof reading response headers")));
            }
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() {
                break;
            }
            if let Some((k, v)) = trimmed.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
            }
        }

        let len: usize = headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let mut resp_body = if method == "HEAD" {
            Vec::new()
        } else {
            vec![0u8; len]
        };
        if method != "HEAD" && len > 0 {
            conn.read_exact(&mut resp_body)?;
        }

        if headers
            .get("connection")
            .is_some_and(|v| v.eq_ignore_ascii_case("close"))
        {
            self.conn = None;
        }

        Ok(HttpResponse {
            status,
            headers,
            body: resp_body,
        })
    }

    pub fn head_pack_len(&mut self, pack_sha256: &str) -> Result<u64, FsError> {
        let resp = self.request("HEAD", &format!("/packs/{pack_sha256}.pack"), &[], &[])?;
        match resp.status {
            200 => resp
                .headers
                .get("content-length")
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| FsError::Corrupt("missing content-length on HEAD".into())),
            404 => Err(FsError::NotFound(format!("{pack_sha256}.pack"))),
            s => Err(FsError::Corrupt(format!("unexpected HTTP {s} on HEAD"))),
        }
    }

    pub fn get_pack_range(
        &mut self,
        pack_sha256: &str,
        range_expr: &str,
        expected_len: usize,
    ) -> Result<Vec<u8>, FsError> {
        let resp = self.request(
            "GET",
            &format!("/packs/{pack_sha256}.pack"),
            &[("Range", range_expr)],
            &[],
        )?;
        match resp.status {
            206 => {
                if resp.body.len() != expected_len {
                    return Err(FsError::Corrupt(format!(
                        "range {range_expr} returned {} bytes, expected {expected_len}",
                        resp.body.len()
                    )));
                }
                Ok(resp.body)
            }
            404 => Err(FsError::NotFound(format!("{pack_sha256}.pack"))),
            416 => Err(FsError::BadLayer(format!("range not satisfiable: {range_expr}"))),
            s => Err(FsError::Corrupt(format!("unexpected HTTP {s} on Range GET"))),
        }
    }

    pub fn commit_head(
        &mut self,
        sandbox_id: &str,
        req: &CommitHeadRequest,
    ) -> Result<FencedPackHead, FsError> {
        let body = serde_json::to_vec(req).map_err(|e| FsError::Corrupt(e.to_string()))?;
        let resp = self.request(
            "POST",
            &format!("/heads/{sandbox_id}"),
            &[("Content-Type", "application/json")],
            &body,
        )?;
        match resp.status {
            200 => serde_json::from_slice(&resp.body)
                .map_err(|e| FsError::Corrupt(format!("head reply: {e}"))),
            409 => Err(FsError::BadLayer(
                String::from_utf8_lossy(&resp.body).into_owned(),
            )),
            404 => Err(FsError::NotFound(sandbox_id.to_owned())),
            s => Err(FsError::Corrupt(format!(
                "HTTP {s}: {}",
                String::from_utf8_lossy(&resp.body)
            ))),
        }
    }
}

// ---- L1 -> L2 -> L3 TieredPackHydrator & WokenPackSession ------------------

struct ClientPools {
    l2: Vec<(String, Mutex<Option<KeepAliveRangeClient>>)>,
    l3: Option<(String, Mutex<Option<KeepAliveRangeClient>>)>,
}

impl ClientPools {
    fn with_client<T>(
        url: &str,
        slot: &Mutex<Option<KeepAliveRangeClient>>,
        f: impl FnOnce(&mut KeepAliveRangeClient) -> Result<T, FsError>,
    ) -> Result<T, FsError> {
        let mut guard = slot.lock().unwrap();
        if guard.is_none() {
            *guard = Some(KeepAliveRangeClient::new(url)?);
        }
        f(guard.as_mut().unwrap())
    }
}

#[derive(Clone)]
pub struct TieredPackHydrator {
    l1_dir: PathBuf,
    pools: Arc<ClientPools>,
}

impl TieredPackHydrator {
    pub fn new(
        l1_dir: impl Into<PathBuf>,
        l2_peers: Vec<String>,
        l3_fallback: Option<String>,
    ) -> Result<Self, FsError> {
        let l1_dir = l1_dir.into();
        std::fs::create_dir_all(&l1_dir)?;
        let l2 = l2_peers
            .into_iter()
            .map(|u| (u, Mutex::new(None)))
            .collect();
        let l3 = l3_fallback.map(|u| (u, Mutex::new(None)));
        Ok(TieredPackHydrator {
            l1_dir,
            pools: Arc::new(ClientPools { l2, l3 }),
        })
    }

    pub fn l1_dir(&self) -> &Path {
        &self.l1_dir
    }

    fn l1_full_pack_path(&self, sha: &str) -> PathBuf {
        self.l1_dir.join(format!("{sha}.pack"))
    }

    fn l1_hot_slab_cache_path(&self, sha: &str) -> PathBuf {
        self.l1_dir.join(format!("{sha}.hotslab"))
    }

    fn l1_cold_chunk_cache_path(&self, sha: &str, chunk_idx: u32) -> PathBuf {
        self.l1_dir.join(format!("{sha}.chunk.{chunk_idx}"))
    }

    fn atomic_write_l1(&self, target: &Path, bytes: &[u8]) -> std::io::Result<()> {
        let tmp = target.with_extension(format!(
            "tmp-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::write(&tmp, bytes)?;
        std::fs::rename(&tmp, target)
    }

    fn fetch_verified_hot_slab_from_endpoint(
        url: &str,
        slot: &Mutex<Option<KeepAliveRangeClient>>,
        pack_sha256: &str,
        known_hot_slab_end: Option<u64>,
    ) -> Result<(HydratedHotSlab, Vec<u8>, u64, u64), FsError> {
        ClientPools::with_client(url, slot, |client| {
            let mut range_gets = 0u64;
            let mut transferred = 0u64;
            let (end, maybe_footer) = match known_hot_slab_end {
                Some(e) => (e, None),
                None => {
                    let tail = client.get_pack_range(
                        pack_sha256,
                        &format!("bytes=-{FOOTER_LEN}"),
                        FOOTER_LEN,
                    )?;
                    range_gets += 1;
                    transferred += tail.len() as u64;
                    let footer = PackFooter::decode(&tail)?;
                    (footer.hot_slab_end, Some(footer))
                }
            };
            if end == 0 {
                return Err(FsError::Corrupt("zero hot_slab_end".into()));
            }
            let range_hdr = format!("bytes=0-{}", end - 1);
            let prefix = client.get_pack_range(pack_sha256, &range_hdr, end as usize)?;
            range_gets += 1;
            transferred += prefix.len() as u64;

            let hot = HydratedHotSlab::from_prefix_bytes(&prefix)?;
            if let Some(footer) = maybe_footer {
                if footer.hot_slab_sha256 != hot.header.hot_slab_sha256
                    || footer.hot_slab_uncompressed_len != hot.header.hot_slab_uncompressed_len
                {
                    return Err(FsError::Corrupt("footer and header hot slab digest mismatch".into()));
                }
            }
            Ok((hot, prefix, range_gets, transferred))
        })
    }

    /// Wake `[0 .. hot_slab_end)` checking L1 local disk first, then L2 LAN
    /// peers with a single HTTP `Range: bytes=0-<end>` GET, and failing over to
    /// L3 on any L2 miss, connection failure, or SHA-256 verification error.
    pub fn wake_hot_slab(
        &self,
        pack_sha256: &str,
        known_hot_slab_end: Option<u64>,
    ) -> Result<WokenPackSession, FsError> {
        if !FencedPackRegistry::valid_pack_sha256(pack_sha256) {
            return Err(FsError::BadLayer(format!("invalid pack_sha256 {pack_sha256:?}")));
        }

        let mut last_err: Option<FsError> = None;

        // 1. Check L1 full pack file or cached verified Hot-Slab prefix.
        let full_l1 = self.l1_full_pack_path(pack_sha256);
        if full_l1.exists() {
            match crate::pack::SleepPackReader::open_hot_slab_only(&full_l1, known_hot_slab_end) {
                Ok(hot) => {
                    return Ok(WokenPackSession::new(
                        pack_sha256.to_owned(),
                        WakeTier::L1Local,
                        hot,
                        self.clone(),
                        SessionHydrationStats::default(),
                    ));
                }
                Err(e) => last_err = Some(e),
            }
        }

        let cached_hs = self.l1_hot_slab_cache_path(pack_sha256);
        if cached_hs.exists() {
            if let Ok(bytes) = std::fs::read(&cached_hs) {
                let ok_len = known_hot_slab_end.is_none_or(|e| bytes.len() as u64 == e);
                if ok_len {
                    match HydratedHotSlab::from_prefix_bytes(&bytes) {
                        Ok(hot) => {
                            return Ok(WokenPackSession::new(
                                pack_sha256.to_owned(),
                                WakeTier::L1Local,
                                hot,
                                self.clone(),
                                SessionHydrationStats::default(),
                            ));
                        }
                        Err(e) => last_err = Some(e),
                    }
                }
            }
        }

        let mut l2_failovers = 0u64;

        // 2. Try L2 LAN HTTP Range peers.
        for (url, slot) in &self.pools.l2 {
            match Self::fetch_verified_hot_slab_from_endpoint(
                url,
                slot,
                pack_sha256,
                known_hot_slab_end,
            ) {
                Ok((hot, prefix, gets, bytes)) => {
                    let _ = self.atomic_write_l1(&cached_hs, &prefix);
                    let stats = SessionHydrationStats {
                        wake_http_range_gets: gets,
                        wake_bytes_transferred: bytes,
                        l2_failovers,
                        ..SessionHydrationStats::default()
                    };
                    return Ok(WokenPackSession::new(
                        pack_sha256.to_owned(),
                        WakeTier::L2LanPeer,
                        hot,
                        self.clone(),
                        stats,
                    ));
                }
                Err(e) => {
                    l2_failovers += 1;
                    last_err = Some(e);
                }
            }
        }

        // 3. Fallback to L3 HTTP Range endpoint.
        if let Some((url, slot)) = &self.pools.l3 {
            match Self::fetch_verified_hot_slab_from_endpoint(
                url,
                slot,
                pack_sha256,
                known_hot_slab_end,
            ) {
                Ok((hot, prefix, gets, bytes)) => {
                    let _ = self.atomic_write_l1(&cached_hs, &prefix);
                    let stats = SessionHydrationStats {
                        wake_http_range_gets: gets,
                        wake_bytes_transferred: bytes,
                        l2_failovers,
                        ..SessionHydrationStats::default()
                    };
                    return Ok(WokenPackSession::new(
                        pack_sha256.to_owned(),
                        WakeTier::L3Fallback,
                        hot,
                        self.clone(),
                        stats,
                    ));
                }
                Err(e) => last_err = Some(e),
            }
        }

        Err(last_err.unwrap_or_else(|| FsError::NotFound(format!("{pack_sha256}.pack"))))
    }

    fn fetch_verified_cold_chunk(
        &self,
        pack_sha256: &str,
        chunk_idx: u32,
        rec: &ColdChunkRecord,
        dict: Option<&[u8]>,
        stats: &Mutex<SessionHydrationStats>,
    ) -> Result<Vec<u8>, FsError> {
        let mut last_err: Option<FsError> = None;

        // 1. Check L1 cached chunk or L1 full pack file.
        let chunk_l1 = self.l1_cold_chunk_cache_path(pack_sha256, chunk_idx);
        if chunk_l1.exists() {
            if let Ok(comp) = std::fs::read(&chunk_l1) {
                match decompress_and_verify_cold_chunk(&comp, rec.uncompressed_len, &rec.sha256, dict)
                {
                    Ok(raw) => {
                        stats.lock().unwrap().l1_cold_hits += 1;
                        return Ok(raw);
                    }
                    Err(e) => last_err = Some(e),
                }
            }
        }

        let full_l1 = self.l1_full_pack_path(pack_sha256);
        if full_l1.exists() {
            if let Ok(mut f) = std::fs::File::open(&full_l1) {
                if f.seek(SeekFrom::Start(rec.offset)).is_ok() {
                    let mut comp = vec![0u8; rec.compressed_len as usize];
                    if f.read_exact(&mut comp).is_ok() {
                        match decompress_and_verify_cold_chunk(
                            &comp,
                            rec.uncompressed_len,
                            &rec.sha256,
                            dict,
                        ) {
                            Ok(raw) => {
                                stats.lock().unwrap().l1_cold_hits += 1;
                                return Ok(raw);
                            }
                            Err(e) => last_err = Some(e),
                        }
                    }
                }
            }
        }

        if rec.compressed_len == 0 {
            return Err(FsError::Corrupt("zero-length compressed cold chunk".into()));
        }
        let end_inclusive = rec
            .offset
            .checked_add(rec.compressed_len as u64 - 1)
            .ok_or_else(|| FsError::Corrupt("cold chunk range overflow".into()))?;
        let range_hdr = format!("bytes={}-{end_inclusive}", rec.offset);

        // 2. Try L2 LAN HTTP Range peers.
        for (url, slot) in &self.pools.l2 {
            let attempt = ClientPools::with_client(url, slot, |client| {
                let comp = client.get_pack_range(
                    pack_sha256,
                    &range_hdr,
                    rec.compressed_len as usize,
                )?;
                let raw = decompress_and_verify_cold_chunk(
                    &comp,
                    rec.uncompressed_len,
                    &rec.sha256,
                    dict,
                )?;
                Ok((comp, raw))
            });
            match attempt {
                Ok((comp, raw)) => {
                    let _ = self.atomic_write_l1(&chunk_l1, &comp);
                    stats.lock().unwrap().l2_cold_fetches += 1;
                    return Ok(raw);
                }
                Err(e) => {
                    stats.lock().unwrap().l2_failovers += 1;
                    last_err = Some(e);
                }
            }
        }

        // 3. Fallback to L3 HTTP Range endpoint.
        if let Some((url, slot)) = &self.pools.l3 {
            let attempt = ClientPools::with_client(url, slot, |client| {
                let comp = client.get_pack_range(
                    pack_sha256,
                    &range_hdr,
                    rec.compressed_len as usize,
                )?;
                let raw = decompress_and_verify_cold_chunk(
                    &comp,
                    rec.uncompressed_len,
                    &rec.sha256,
                    dict,
                )?;
                Ok((comp, raw))
            });
            match attempt {
                Ok((comp, raw)) => {
                    let _ = self.atomic_write_l1(&chunk_l1, &comp);
                    stats.lock().unwrap().l3_cold_fetches += 1;
                    return Ok(raw);
                }
                Err(e) => last_err = Some(e),
            }
        }

        Err(last_err.unwrap_or_else(|| {
            FsError::NotFound(format!("{pack_sha256}.pack cold chunk {chunk_idx}"))
        }))
    }
}

/// Live woken sandbox pack session serving zero pages from bitmap in O(1),
/// hot working-set entries from RAM in O(1), and cold chunks lazily via HTTP Range.
pub struct WokenPackSession {
    pack_sha256: String,
    wake_tier: WakeTier,
    hot: Arc<HydratedHotSlab>,
    hydrator: TieredPackHydrator,
    cold_ram_cache: Mutex<HashMap<u32, Arc<Vec<u8>>>>,
    stats: Mutex<SessionHydrationStats>,
}

impl WokenPackSession {
    fn new(
        pack_sha256: String,
        wake_tier: WakeTier,
        hot: HydratedHotSlab,
        hydrator: TieredPackHydrator,
        initial_stats: SessionHydrationStats,
    ) -> Self {
        WokenPackSession {
            pack_sha256,
            wake_tier,
            hot: Arc::new(hot),
            hydrator,
            cold_ram_cache: Mutex::new(HashMap::new()),
            stats: Mutex::new(initial_stats),
        }
    }

    pub fn pack_sha256(&self) -> &str {
        &self.pack_sha256
    }

    pub fn wake_tier(&self) -> WakeTier {
        self.wake_tier
    }

    pub fn hot_slab(&self) -> &HydratedHotSlab {
        &self.hot
    }

    pub fn stats(&self) -> SessionHydrationStats {
        self.stats.lock().unwrap().clone()
    }

    fn resolve_block(&self, placement: &BlockPlacement) -> Result<Vec<u8>, FsError> {
        match *placement {
            BlockPlacement::Zero { .. } => {
                let bytes = self
                    .hot
                    .read_hot_or_zero_block(placement)?
                    .expect("zero block resolves");
                self.stats.lock().unwrap().zero_page_hits += 1;
                Ok(bytes)
            }
            BlockPlacement::Hot { .. } => {
                let bytes = self
                    .hot
                    .read_hot_or_zero_block(placement)?
                    .expect("hot block resolves");
                self.stats.lock().unwrap().hot_slab_hits += 1;
                Ok(bytes)
            }
            BlockPlacement::Cold {
                chunk_idx,
                inner_offset,
                len,
            } => {
                let cached = self.cold_ram_cache.lock().unwrap().get(&chunk_idx).cloned();
                let chunk_bytes = if let Some(c) = cached {
                    c
                } else {
                    let rec = *self.hot.cold_chunks.get(chunk_idx as usize).ok_or_else(|| {
                        FsError::Corrupt(format!("missing cold chunk record {chunk_idx}"))
                    })?;
                    let fetched = Arc::new(self.hydrator.fetch_verified_cold_chunk(
                        &self.pack_sha256,
                        chunk_idx,
                        &rec,
                        self.hot.dict_slice(),
                        &self.stats,
                    )?);
                    self.cold_ram_cache
                        .lock()
                        .unwrap()
                        .insert(chunk_idx, fetched.clone());
                    fetched
                };
                let start = inner_offset as usize;
                let end = start + len as usize;
                if end > chunk_bytes.len() {
                    return Err(FsError::Corrupt("cold block slice out of bounds".into()));
                }
                Ok(chunk_bytes[start..end].to_vec())
            }
        }
    }

    pub fn read_entry(&self, path: &str) -> Result<Vec<u8>, FsError> {
        let meta = self
            .hot
            .manifest
            .lookup_entry(path)
            .ok_or_else(|| FsError::NotFound(path.to_owned()))?;
        let mut out = Vec::with_capacity(meta.size as usize);
        for blk in &meta.blocks {
            out.extend_from_slice(&self.resolve_block(blk)?);
        }
        if chunk::hex(&sha256_bytes(&out)) != meta.sha256 {
            return Err(FsError::Corrupt(format!("entry {path} sha256 mismatch")));
        }
        Ok(out)
    }

    pub fn read_page(&self, page_idx: u64) -> Result<[u8; PAGE_SIZE], FsError> {
        let placement = self
            .hot
            .manifest
            .lookup_page_placement(page_idx)
            .ok_or_else(|| FsError::NotFound(format!("page {page_idx}")))?;
        let v = self.resolve_block(&placement)?;
        if v.len() != PAGE_SIZE {
            return Err(FsError::Corrupt("invalid page length".into()));
        }
        let mut page = [0u8; PAGE_SIZE];
        page.copy_from_slice(&v);
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pack::{HotSlabConfig, PackEntryInput, PackPageInput, SleepPackBuilder};

    fn synth_bytes(len: usize, seed: u64) -> Vec<u8> {
        let mut x = seed | 1;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x & 0xff) as u8
            })
            .collect()
    }

    #[test]
    fn http_range_keepalive_reuse_416_404_and_409_fencing() {
        let dir = tempfile::tempdir().unwrap();
        let packs_dir = dir.path().join("packs");
        std::fs::create_dir_all(&packs_dir).unwrap();

        let mut builder = SleepPackBuilder::new(HotSlabConfig::default());
        builder
            .add_entry(PackEntryInput {
                path: "hot.txt".into(),
                data: b"wake fast from byte zero".repeat(50),
                explicit_hot: true,
                executable: false,
            })
            .unwrap();
        builder
            .add_entry(PackEntryInput {
                path: "cold.bin".into(),
                data: synth_bytes(180 * 1024, 11),
                explicit_hot: false,
                executable: false,
            })
            .unwrap();
        let built = builder.build().unwrap();
        let sha = built.pack_sha256.clone();
        std::fs::write(packs_dir.join(format!("{sha}.pack")), &built.bytes).unwrap();

        let reg = Arc::new(FencedPackRegistry::new_in_memory());
        let srv = PackRangeServer::new(&packs_dir, reg);
        let mut handle = srv.spawn("127.0.0.1:0").unwrap();

        let mut client = KeepAliveRangeClient::new(&handle.base_url()).unwrap();
        // 1. HEAD returns exact length.
        let total = client.head_pack_len(&sha).unwrap();
        assert_eq!(total, built.bytes.len() as u64);

        // 2. Sequential Range GETs reuse the same TCP connection.
        let s1 = client.get_pack_range(&sha, "bytes=0-63", 64).unwrap();
        assert_eq!(s1, &built.bytes[0..64]);
        let s2 = client.get_pack_range(&sha, "bytes=64-127", 64).unwrap();
        assert_eq!(s2, &built.bytes[64..128]);

        // 3. Invalid range -> 416 Range Not Satisfiable.
        let bad_range = client.request(
            "GET",
            &format!("/packs/{sha}.pack"),
            &[("Range", &format!("bytes={total}-{}", total + 10))],
            &[],
        ).unwrap();
        assert_eq!(bad_range.status, 416);

        // 4. Missing pack -> 404 Not Found.
        let missing_sha = "f".repeat(64);
        assert!(matches!(
            client.head_pack_len(&missing_sha),
            Err(FsError::NotFound(_))
        ));

        // 5. Monotonic fenced head POST -> 200 OK then 409 Conflict on stale/equal seq.
        let h1 = client
            .commit_head(
                "sandbox-alpha",
                &CommitHeadRequest {
                    seq: 10,
                    lease_id: "lease-10".into(),
                    pack_sha256: sha.clone(),
                    hot_slab_end: built.header.hot_slab_end,
                },
            )
            .unwrap();
        assert_eq!(h1.seq, 10);

        let stale = client.commit_head(
            "sandbox-alpha",
            &CommitHeadRequest {
                seq: 9,
                lease_id: "lease-9-old-worker".into(),
                pack_sha256: missing_sha,
                hot_slab_end: built.header.hot_slab_end,
            },
        );
        assert!(matches!(stale, Err(FsError::BadLayer(_))));

        // Verify all requests ran over 1 accepted TCP connection via Keep-Alive!
        assert_eq!(
            handle.server().metrics.connections_accepted.load(Ordering::Relaxed),
            1
        );
        assert!(
            handle
                .server()
                .metrics
                .keepalive_reused_requests
                .load(Ordering::Relaxed)
                >= 5
        );

        handle.shutdown();
    }

    #[test]
    fn tiered_hydrator_wakes_in_one_range_get_and_fails_over_l2_to_l3_on_drop_or_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let l1_dir = dir.path().join("l1");
        let l2_dir = dir.path().join("l2");
        let l3_dir = dir.path().join("l3");
        std::fs::create_dir_all(&l2_dir).unwrap();
        std::fs::create_dir_all(&l3_dir).unwrap();

        let mut builder = SleepPackBuilder::new(HotSlabConfig::default());
        let hot_data = b"hot working set code ".repeat(200);
        let cold_data = synth_bytes(300 * 1024, 9001);
        builder
            .add_entry(PackEntryInput {
                path: "workspace/app.py".into(),
                data: hot_data.clone(),
                explicit_hot: true,
                executable: false,
            })
            .unwrap();
        builder
            .add_entry(PackEntryInput {
                path: "target/release/deps.rlib".into(),
                data: cold_data.clone(),
                explicit_hot: false,
                executable: false,
            })
            .unwrap();
        builder.add_page(PackPageInput {
            page_idx: 0,
            data: [0u8; PAGE_SIZE],
            explicit_hot: true,
        });
        let hot_page = [0xab; PAGE_SIZE];
        builder.add_page(PackPageInput {
            page_idx: 1,
            data: hot_page,
            explicit_hot: true,
        });

        let built = builder.build().unwrap();
        let sha = built.pack_sha256.clone();
        let hot_end = built.header.hot_slab_end;

        std::fs::write(l2_dir.join(format!("{sha}.pack")), &built.bytes).unwrap();
        std::fs::write(l3_dir.join(format!("{sha}.pack")), &built.bytes).unwrap();

        let mut l2_srv = PackRangeServer::new(&l2_dir, Arc::new(FencedPackRegistry::new_in_memory()))
            .spawn("127.0.0.1:0")
            .unwrap();
        let mut l3_srv = PackRangeServer::new(&l3_dir, Arc::new(FencedPackRegistry::new_in_memory()))
            .spawn("127.0.0.1:0")
            .unwrap();

        let hydrator = TieredPackHydrator::new(
            &l1_dir,
            vec![l2_srv.base_url()],
            Some(l3_srv.base_url()),
        )
        .unwrap();

        // Wake against L2 with known hot_slab_end -> exactly 1 HTTP Range GET!
        let session = hydrator.wake_hot_slab(&sha, Some(hot_end)).unwrap();
        assert_eq!(session.wake_tier(), WakeTier::L2LanPeer);
        assert_eq!(session.stats().wake_http_range_gets, 1);
        assert_eq!(
            l2_srv.server().metrics.range_gets.load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            l3_srv.server().metrics.range_gets.load(Ordering::Relaxed),
            0
        );

        // Zero page and hot entry require ZERO further HTTP requests.
        assert_eq!(session.read_page(0).unwrap(), [0u8; PAGE_SIZE]);
        assert_eq!(session.read_page(1).unwrap(), hot_page);
        assert_eq!(session.read_entry("workspace/app.py").unwrap(), hot_data);
        assert_eq!(
            l2_srv.server().metrics.range_gets.load(Ordering::Relaxed),
            1
        );

        // Now shut down L2 mid-session -> lazy cold-chunk read seamlessly fails over to L3!
        l2_srv.shutdown();
        assert_eq!(
            session.read_entry("target/release/deps.rlib").unwrap(),
            cold_data
        );
        assert!(session.stats().l3_cold_fetches >= 1);
        assert!(session.stats().l2_failovers >= 1);

        // Second wake hits L1 local cache with 0 network calls!
        let session_l1 = hydrator.wake_hot_slab(&sha, Some(hot_end)).unwrap();
        assert_eq!(session_l1.wake_tier(), WakeTier::L1Local);
        assert_eq!(session_l1.stats().wake_http_range_gets, 0);
        // Cold chunks were also cached into L1 during the first read!
        assert_eq!(
            session_l1.read_entry("target/release/deps.rlib").unwrap(),
            cold_data
        );
        assert!(session_l1.stats().l1_cold_hits >= 1);

        // Also test corrupted L2 payload failing over cleanly to L3 without poisoning!
        let l1_clean = dir.path().join("l1_clean");
        let l2_bad_dir = dir.path().join("l2_bad");
        std::fs::create_dir_all(&l2_bad_dir).unwrap();
        let mut poisoned = built.bytes.clone();
        poisoned[70] ^= 0xff;
        std::fs::write(l2_bad_dir.join(format!("{sha}.pack")), &poisoned).unwrap();
        let mut l2_bad_srv =
            PackRangeServer::new(&l2_bad_dir, Arc::new(FencedPackRegistry::new_in_memory()))
                .spawn("127.0.0.1:0")
                .unwrap();

        let hydrator_poison = TieredPackHydrator::new(
            &l1_clean,
            vec![l2_bad_srv.base_url()],
            Some(l3_srv.base_url()),
        )
        .unwrap();
        let recovered = hydrator_poison.wake_hot_slab(&sha, Some(hot_end)).unwrap();
        assert_eq!(recovered.wake_tier(), WakeTier::L3Fallback);
        assert_eq!(recovered.stats().l2_failovers, 1);
        assert_eq!(recovered.read_entry("workspace/app.py").unwrap(), hot_data);

        l2_bad_srv.shutdown();
        l3_srv.shutdown();
    }

    #[test]
    fn concurrent_fenced_head_posts_enforce_strict_monotonic_winner() {
        let dir = tempfile::tempdir().unwrap();
        let reg = Arc::new(FencedPackRegistry::open(&dir.path().join("heads.json")).unwrap());
        let srv = PackRangeServer::new(dir.path().join("packs"), reg.clone());
        let mut handle = srv.spawn("127.0.0.1:0").unwrap();
        let url = handle.base_url();

        let seqs = [4u64, 12, 7, 19, 12, 3, 19, 15, 1];
        std::thread::scope(|s| {
            let mut joins = Vec::new();
            for (idx, &seq) in seqs.iter().enumerate() {
                let u = url.clone();
                joins.push(s.spawn(move || {
                    let mut c = KeepAliveRangeClient::new(&u).unwrap();
                    let sha = format!("{:064x}", seq);
                    c.commit_head(
                        "sbx-race",
                        &CommitHeadRequest {
                            seq,
                            lease_id: format!("worker-{idx}-seq-{seq}"),
                            pack_sha256: sha,
                            hot_slab_end: 4096,
                        },
                    )
                }));
            }
            let results: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
            // At least one thread with seq=19 succeeded, and duplicate seq=19 lost with BadLayer (409).
            let winners_19 = results
                .iter()
                .filter(|r| matches!(r, Ok(h) if h.seq == 19))
                .count();
            assert_eq!(winners_19, 1);
        });

        let final_head = reg.get_head("sbx-race").unwrap();
        assert_eq!(final_head.seq, 19);
        assert_eq!(final_head.pack_sha256, format!("{:064x}", 19));
        handle.shutdown();
    }

    #[test]
    fn cold_open_without_known_end_and_http_keepalive_pipelining_work() {
        let dir = tempfile::tempdir().unwrap();
        let packs_dir = dir.path().join("packs");
        let l1_dir = dir.path().join("l1");
        std::fs::create_dir_all(&packs_dir).unwrap();

        let mut builder = SleepPackBuilder::new(HotSlabConfig::default());
        builder
            .add_entry(PackEntryInput {
                path: "cfg/boot.json".into(),
                data: b"{\"boot\":true}\n".repeat(32),
                explicit_hot: true,
                executable: false,
            })
            .unwrap();
        let built = builder.build().unwrap();
        let sha = built.pack_sha256.clone();
        std::fs::write(packs_dir.join(format!("{sha}.pack")), &built.bytes).unwrap();

        let srv = PackRangeServer::new(&packs_dir, Arc::new(FencedPackRegistry::new_in_memory()));
        let mut handle = srv.spawn("127.0.0.1:0").unwrap();

        // 1. Cold open without known hot_slab_end (1 tail Range read + 1 prefix Range read).
        let hydrator = TieredPackHydrator::new(&l1_dir, vec![handle.base_url()], None).unwrap();
        let session = hydrator.wake_hot_slab(&sha, None).unwrap();
        assert_eq!(session.stats().wake_http_range_gets, 2);
        assert_eq!(
            session.read_entry("cfg/boot.json").unwrap(),
            b"{\"boot\":true}\n".repeat(32)
        );

        // 2. True HTTP/1.1 Keep-Alive pipelining: write 2 Range GETs in one buffer, read 2 206 responses.
        let mut raw = TcpStream::connect(handle.local_addr()).unwrap();
        let pipelined = format!(
            "GET /packs/{sha}.pack HTTP/1.1\r\nHost: {}\r\nRange: bytes=0-7\r\nConnection: keep-alive\r\n\r\n\
             GET /packs/{sha}.pack HTTP/1.1\r\nHost: {}\r\nRange: bytes=8-15\r\nConnection: close\r\n\r\n",
            handle.local_addr(),
            handle.local_addr()
        );
        raw.write_all(pipelined.as_bytes()).unwrap();
        let mut all_resp = Vec::new();
        raw.read_to_end(&mut all_resp).unwrap();
        let text = String::from_utf8_lossy(&all_resp);
        assert_eq!(text.matches("HTTP/1.1 206 Partial Content").count(), 2);
        assert!(all_resp.windows(8).any(|w| w == b"NDFSPK01"));

        handle.shutdown();
    }
}
