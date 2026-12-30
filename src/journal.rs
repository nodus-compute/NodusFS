// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The provenance journal: append-only JSONL, one record per session op,
//! replayable into a session's overlay state, tieable to relay receipts via
//! `receipt_seq`. Same durability contract as the receipt log: LineWriter
//! flush per record, fsync on commit/drop, torn tail dropped on replay.

use crate::FsError;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub struct Journal {
    inner: Mutex<BufWriter<File>>,
    pub path: PathBuf,
    pub bytes_written: std::sync::atomic::AtomicU64,
}

impl Journal {
    pub fn open(path: &Path) -> Result<Journal, FsError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Journal {
            inner: Mutex::new(BufWriter::new(file)),
            path: path.to_path_buf(),
            bytes_written: std::sync::atomic::AtomicU64::new(0),
        })
    }

    pub fn record(&self, value: serde_json::Value) {
        let Ok(mut line) = serde_json::to_string(&value) else { return };
        line.push('\n');
        let mut f = self.inner.lock().unwrap();
        let _ = f.write_all(line.as_bytes());
        let _ = f.flush(); // LineWriter-class flush; fsync arrives on commit/drop
        self.bytes_written.fetch_add(line.len() as u64, std::sync::atomic::Ordering::Relaxed);
    }

    /// Durability point: flush + fdatasync (the file is append-only, so
    /// data + size are the only metadata that can matter).
    pub fn sync(&self) {
        crate::session::trace_drop("journal sync enter");
        let mut f = self.inner.lock().unwrap();
        let _ = f.flush();
        let _ = f.get_ref().sync_data();
        crate::session::trace_drop("journal sync exit");
    }

    /// Replay: parse every complete line, skipping a torn tail (last line
    /// without `\n`) — the same contract the relay receipt log keeps.
    pub fn replay(path: &Path) -> Result<Vec<serde_json::Value>, FsError> {
        if !path.exists() {
            return Ok(Vec::new());
        }
        let raw = std::fs::read(path)?;
        let end = raw.iter().rposition(|&b| b == b'\n').map(|i| i + 1).unwrap_or(0);
        let mut out = Vec::new();
        for line in std::str::from_utf8(&raw[..end]).unwrap_or("").lines() {
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
                out.push(v);
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_then_replay_roundtrips_and_drops_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ops.jsonl");
        {
            let j = Journal::open(&path).unwrap();
            j.record(serde_json::json!({"op": "write", "path": "a"}));
            j.record(serde_json::json!({"op": "commit"}));
            // Torn tail: raw bytes without a newline.
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new().append(true).open(&path).unwrap();
            write!(f, "{{\"op\": \"tor").unwrap();
        }
        let rows = Journal::replay(&path).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["op"], "write");
        assert_eq!(rows[1]["op"], "commit");
    }
}
