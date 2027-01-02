// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! POSIX trees over ordinary NodusFS layers: regular files, the executable bit, symlinks and empty directories.
//!
//! Like git, a tree keeps the executable bit, symlinks and (here) empty directories, not owners, other mode bits or
//! times. Attributes ride in the layer as reserved entries, so the existing merge, dedup, transfer and rebase paths
//! carry them per path with no change to the frozen manifest format:
//!
//! - `.nodusfs/x/<path>`: the file at `<path>` is executable (no content)
//! - `.nodusfs/l/<path>`: a symlink; its content is the target
//! - `.nodusfs/d/<path>`: a directory, recorded only when it is empty (no content)
//!
//! Every other entry is a regular file. Tree files are cut at fixed 64 KiB boundaries (`tree_chunks`), so a client
//! without a store computes the same addresses as the store does.

use crate::chunk;
use crate::layer::EntryManifest;
use crate::store::NodusStore;
use crate::{Addr, FsError, LayerId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// The store's directory of `StatCache` files. Nothing in it is needed: `gc` drops it.
pub(crate) const STAT_CACHE: &str = "stat-cache";
pub const EXEC: &str = ".nodusfs/x/";
pub const LINK: &str = ".nodusfs/l/";
pub const DIR: &str = ".nodusfs/d/";
pub const RESERVED: &str = ".nodusfs";
pub const MAX_PATH: usize = 4096;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    File,
    Exec,
    Link,
    Dir,
}

/// An I/O error that says which file it was about.
fn named(path: &Path, e: std::io::Error) -> FsError {
    FsError::Io(std::io::Error::new(e.kind(), format!("{}: {e}", path.display())))
}

fn bad(msg: String) -> FsError {
    FsError::BadLayer(msg)
}

/// A logical path: relative, '/'-separated, no empty, "." or ".." component, no NUL, not under the reserved name.
pub fn check_path(p: &str) -> Result<(), FsError> {
    if p.is_empty()
        || p.len() > MAX_PATH
        || p.contains('\0')
        || p.starts_with('/')
        || p.split('/').any(|c| c.is_empty() || c == "." || c == "..")
        || p == RESERVED
        || p.starts_with(".nodusfs/")
    {
        return Err(bad(format!("invalid tree path {p:?}")));
    }
    Ok(())
}

/// The kind and logical path of a stored entry path.
pub fn classify(path: &str) -> Result<(Kind, &str), FsError> {
    let (kind, logical) = if let Some(p) = path.strip_prefix(EXEC) {
        (Kind::Exec, p)
    } else if let Some(p) = path.strip_prefix(LINK) {
        (Kind::Link, p)
    } else if let Some(p) = path.strip_prefix(DIR) {
        (Kind::Dir, p)
    } else {
        (Kind::File, path)
    };
    check_path(logical)?;
    Ok((kind, logical))
}

fn ancestors(p: &str) -> impl Iterator<Item = &str> {
    p.match_indices('/').map(move |(i, _)| &p[..i])
}

/// Within a prefix ("" is the whole tree).
pub fn under(prefix: &str, logical: &str) -> bool {
    prefix.is_empty()
        || logical == prefix
        || (logical.len() > prefix.len() && logical.starts_with(prefix) && logical.as_bytes()[prefix.len()] == b'/')
}

/// A valid tree: unique valid paths; at most one of file, symlink or directory per logical path; an executable mark
/// only on a file; no file or symlink above any other path; marks and directories carry no content; a symlink has a
/// non-empty target.
pub fn validate(entries: &[EntryManifest]) -> Result<(), FsError> {
    let mut kinds: HashMap<&str, Kind> = HashMap::new();
    let mut seen = HashSet::new();
    let mut exec = Vec::new();
    for e in entries {
        if !seen.insert(e.path.as_str()) {
            return Err(bad(format!("duplicate entry {}", e.path)));
        }
        let (k, p) = classify(&e.path)?;
        match k {
            Kind::Exec | Kind::Dir if e.size != 0 || !e.chunks.is_empty() => {
                return Err(bad(format!("{} must be empty", e.path)));
            }
            Kind::Link if e.size == 0 || e.size > MAX_PATH as u64 => {
                return Err(bad(format!("symlink {p} needs a target of 1 to {MAX_PATH} bytes")));
            }
            _ => {}
        }
        if k == Kind::Exec {
            exec.push(p);
        } else if kinds.insert(p, k).is_some() {
            return Err(bad(format!("{p} is more than one of file, symlink and directory")));
        }
    }
    if let Some(p) = exec.iter().find(|p| kinds.get(**p) != Some(&Kind::File)) {
        return Err(bad(format!("executable mark on {p}, which is not a file")));
    }
    for p in kinds.keys() {
        if let Some(a) = ancestors(p).find(|a| matches!(kinds.get(a), Some(Kind::File | Kind::Link))) {
            return Err(bad(format!("{a} is a file or symlink but {p} is below it")));
        }
    }
    Ok(())
}

/// After a merge: keep every upsert, drop base entries that conflict with them (the same logical path as another
/// kind, a base file or symlink above an upserted path, anything below an upserted file or symlink) and executable
/// marks left without their file. An upsert that cannot be kept (an executable mark with no file) is an error.
/// The result must validate.
pub fn resolve(upserts: &[EntryManifest], merged: Vec<EntryManifest>) -> Result<Vec<EntryManifest>, FsError> {
    let up_paths: HashSet<&str> = upserts.iter().map(|e| e.path.as_str()).collect();
    let mut up: HashMap<String, Kind> = HashMap::new();
    for e in upserts {
        let (k, p) = classify(&e.path)?;
        if k != Kind::Exec {
            up.insert(p.to_owned(), k);
        }
    }
    let up_ancestors: HashSet<String> =
        up.keys().flat_map(|p| ancestors(p).map(str::to_owned).collect::<Vec<_>>()).collect();
    let mut out: Vec<EntryManifest> = merged
        .into_iter()
        .filter(|e| {
            if up_paths.contains(e.path.as_str()) {
                return true;
            }
            let Ok((k, p)) = classify(&e.path) else { return false };
            if let Some(uk) = up.get(p) {
                let same = if k == Kind::Exec { *uk == Kind::File } else { k == *uk };
                if !same {
                    return false;
                }
            }
            if k != Kind::Dir && up_ancestors.contains(p) {
                return false;
            }
            !ancestors(p).any(|a| matches!(up.get(a), Some(Kind::File | Kind::Link)))
        })
        .collect();
    let files: HashSet<String> = out
        .iter()
        .filter_map(|e| match classify(&e.path) {
            Ok((Kind::File, p)) => Some(p.to_owned()),
            _ => None,
        })
        .collect();
    out.retain(|e| match classify(&e.path) {
        Ok((Kind::Exec, p)) => files.contains(p),
        _ => true,
    });
    // Every upsert lands: an executable mark for a file in neither the upserts nor the base is refused, not dropped.
    if let Some(e) = upserts.iter().find(|e| !out.iter().any(|o| o.path == e.path)) {
        return Err(bad(format!("executable mark {} has no file", e.path)));
    }
    validate(&out)?;
    Ok(out)
}

/// Fixed 64 KiB cuts from byte 0; an empty file has no chunks.
pub fn tree_chunks(data: &[u8]) -> Vec<&[u8]> {
    data.chunks(chunk::CHUNK_SIZE).collect()
}

/// What change detection compares: a file whose size, mtime and inode match its recorded stat is unchanged.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Debug)]
pub struct FileStat {
    pub size: u64,
    pub mtime: i64,
    pub mtime_ns: i64,
    pub ino: u64,
}

impl FileStat {
    pub fn of(m: &std::fs::Metadata) -> FileStat {
        FileStat { size: m.len(), mtime: m.mtime(), mtime_ns: m.mtime_nsec(), ino: m.ino() }
    }
}

pub enum Found {
    File { logical: String, path: PathBuf, exec: bool, stat: FileStat },
    Link { logical: String, target: Vec<u8> },
    EmptyDir { logical: String },
}

/// Walk `root/prefix` for each prefix without following symlinks. Names that are not UTF-8, and sockets, FIFOs and
/// devices, are skipped and counted.
pub fn walk(root: &Path, prefixes: &[String]) -> Result<(Vec<Found>, u64), FsError> {
    let mut out = Vec::new();
    let mut skipped = 0u64;
    for prefix in prefixes {
        if !prefix.is_empty() {
            check_path(prefix)?;
        }
        let start = if prefix.is_empty() { root.to_path_buf() } else { root.join(prefix) };
        let meta = match std::fs::symlink_metadata(&start) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if !meta.is_dir() {
            return Err(bad(format!("{} is not a directory", start.display())));
        }
        let mut stack = vec![(start, prefix.clone())];
        while let Some((dir, logical)) = stack.pop() {
            let mut empty = true;
            for item in std::fs::read_dir(&dir)? {
                let item = item?;
                empty = false;
                let Some(name) = item.file_name().to_str().map(str::to_owned) else {
                    skipped += 1;
                    continue;
                };
                let child = if logical.is_empty() { name } else { format!("{logical}/{name}") };
                if check_path(&child).is_err() {
                    skipped += 1;
                    continue;
                }
                let path = item.path();
                let m = std::fs::symlink_metadata(&path)?;
                let ft = m.file_type();
                if ft.is_dir() {
                    stack.push((path, child));
                } else if ft.is_file() {
                    out.push(Found::File { logical: child, path, exec: m.permissions().mode() & 0o111 != 0, stat: FileStat::of(&m) });
                } else if ft.is_symlink() {
                    use std::os::unix::ffi::OsStrExt;
                    let target = std::fs::read_link(&path)?.as_os_str().as_bytes().to_vec();
                    if target.is_empty() || target.len() > MAX_PATH {
                        skipped += 1;
                    } else {
                        out.push(Found::Link { logical: child, target });
                    }
                } else {
                    skipped += 1;
                }
            }
            if empty && !logical.is_empty() {
                out.push(Found::EmptyDir { logical });
            }
        }
    }
    Ok((out, skipped))
}

/// Where a chunk's bytes can be read again (for upload).
#[derive(Clone)]
pub enum Source {
    File(PathBuf, u64, usize),
    Inline(Vec<u8>),
}

impl Source {
    pub fn read(&self) -> Result<Vec<u8>, FsError> {
        match self {
            Source::Inline(b) => Ok(b.clone()),
            Source::File(p, off, len) => {
                use std::os::unix::fs::FileExt;
                let mut buf = vec![0u8; *len];
                std::fs::File::open(p)?.read_exact_at(&mut buf, *off)?;
                Ok(buf)
            }
        }
    }
}

fn mark(prefix: &str, logical: &str) -> EntryManifest {
    EntryManifest { path: format!("{prefix}{logical}"), chunks: vec![], size: 0 }
}

/// Hash one file in 64 KiB pieces.
fn hash_file(path: &Path) -> Result<(Vec<Addr>, u64), FsError> {
    let mut f = std::fs::File::open(path)?;
    let mut buf = vec![0u8; chunk::CHUNK_SIZE];
    let (mut addrs, mut size) = (Vec::new(), 0u64);
    loop {
        let mut n = 0;
        while n < buf.len() {
            let r = f.read(&mut buf[n..])?;
            if r == 0 {
                break;
            }
            n += r;
        }
        if n == 0 {
            break;
        }
        addrs.push(chunk::addr_of(&buf[..n]));
        size += n as u64;
        if n < buf.len() {
            break;
        }
    }
    Ok((addrs, size))
}

/// A scan: the entries, the sources of every chunk hashed, the stats of the files seen, and the skipped count.
pub type Scan = (Vec<EntryManifest>, HashMap<Addr, Source>, BTreeMap<String, FileStat>, u64);

/// The tree under `prefixes` as entries, hashing only files whose stat differs from `known` (or that `base` lacks).
/// Returns the entries, the sources of every chunk hashed, the new stats, and the skipped count.
pub fn scan(
    root: &Path,
    prefixes: &[String],
    base: &[EntryManifest],
    known: &BTreeMap<String, FileStat>,
    jobs: usize,
) -> Result<Scan, FsError> {
    let (found, skipped) = walk(root, prefixes)?;
    let base_files: HashMap<&str, &EntryManifest> = base.iter().map(|e| (e.path.as_str(), e)).collect();
    let mut entries = Vec::new();
    let mut sources = HashMap::new();
    let mut stats = BTreeMap::new();
    let mut to_hash = Vec::new();
    for f in found {
        match f {
            Found::File { logical, path, exec, stat } => {
                if exec {
                    entries.push(mark(EXEC, &logical));
                }
                match (known.get(&logical), base_files.get(logical.as_str())) {
                    (Some(k), Some(b)) if *k == stat && b.size == stat.size => {
                        entries.push((*b).clone());
                        stats.insert(logical, stat);
                    }
                    _ => to_hash.push((logical, path)),
                }
            }
            Found::Link { logical, target } => {
                let addr = chunk::addr_of(&target);
                entries.push(EntryManifest { path: format!("{LINK}{logical}"), chunks: vec![addr.clone()], size: target.len() as u64 });
                sources.insert(addr, Source::Inline(target));
            }
            Found::EmptyDir { logical } => entries.push(mark(DIR, &logical)),
        }
    }
    let jobs = jobs.max(1);
    type Hashed = Vec<(String, PathBuf, Vec<Addr>, u64, Option<FileStat>)>;
    let results: Vec<Result<Hashed, FsError>> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..jobs)
            .map(|w| {
                let part: Vec<&(String, PathBuf)> = to_hash.iter().skip(w).step_by(jobs).collect();
                s.spawn(move || {
                    let mut out = Vec::new();
                    for (logical, path) in part {
                        let (addrs, size) = hash_file(path)?;
                        let after = std::fs::symlink_metadata(path).ok().map(|m| FileStat::of(&m));
                        out.push((logical.clone(), path.clone(), addrs, size, after));
                    }
                    Ok(out)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    for r in results {
        for (logical, path, addrs, size, after) in r? {
            for (i, a) in addrs.iter().enumerate() {
                let off = i as u64 * chunk::CHUNK_SIZE as u64;
                let len = (size - off).min(chunk::CHUNK_SIZE as u64) as usize;
                sources.entry(a.clone()).or_insert_with(|| Source::File(path.clone(), off, len));
            }
            // Record the stat only if the file kept its size while being read; otherwise the next scan rehashes.
            if let Some(st) = after.filter(|st| st.size == size) {
                stats.insert(logical.clone(), st);
            }
            entries.push(EntryManifest { path: logical, chunks: addrs, size });
        }
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    validate(&entries)?;
    Ok((entries, sources, stats, skipped))
}

/// Upserts and deletes that turn `base` into `desired` within `prefixes`; entries outside them are left alone.
pub fn diff(desired: &[EntryManifest], base: &[EntryManifest], prefixes: &[String]) -> (Vec<EntryManifest>, Vec<String>) {
    let base_map: HashMap<&str, &EntryManifest> = base.iter().map(|e| (e.path.as_str(), e)).collect();
    let want: HashSet<&str> = desired.iter().map(|e| e.path.as_str()).collect();
    let upserts = desired
        .iter()
        .filter(|e| base_map.get(e.path.as_str()).is_none_or(|b| b.chunks != e.chunks || b.size != e.size))
        .cloned()
        .collect();
    let deletes = base
        .iter()
        .filter(|e| !want.contains(e.path.as_str()))
        .filter(|e| classify(&e.path).is_ok_and(|(_, p)| prefixes.iter().any(|pre| under(pre, p))))
        .map(|e| e.path.clone())
        .collect();
    (upserts, deletes)
}

/// Chunk bytes by address, decompressed and checked against the address.
pub trait Fetch {
    fn fetch(&mut self, addrs: &[Addr]) -> Result<HashMap<Addr, Vec<u8>>, FsError>;
}

pub struct StoreFetch<'a>(pub &'a NodusStore);

impl Fetch for StoreFetch<'_> {
    fn fetch(&mut self, addrs: &[Addr]) -> Result<HashMap<Addr, Vec<u8>>, FsError> {
        addrs.iter().map(|a| Ok((a.clone(), self.0.get_chunk(a)?.to_vec()))).collect()
    }
}

#[derive(Clone, Debug)]
pub struct MaterializeOptions {
    /// lchown everything this call creates.
    pub owner: Option<(u32, u32)>,
    /// Leave a path that already exists alone (its stat is not recorded, so the next scan hashes it).
    pub skip_existing: bool,
    pub jobs: usize,
    /// Bytes of chunks a worker fetches per round.
    pub batch_bytes: u64,
}

impl Default for MaterializeOptions {
    fn default() -> Self {
        MaterializeOptions { owner: None, skip_existing: false, jobs: 8, batch_bytes: 32 << 20 }
    }
}

fn chown(path: &Path, owner: Option<(u32, u32)>) -> Result<(), FsError> {
    if let Some((u, g)) = owner {
        std::os::unix::fs::lchown(path, Some(u), Some(g))?;
    }
    Ok(())
}

/// Write a valid tree under `dest`, which must be a directory. Directories come first (refusing to pass through an
/// existing symlink or non-directory), then files in parallel opened with O_NOFOLLOW, then symlinks last, so no
/// write ever goes through a symlink. Returns the stats of the files written.
pub fn materialize<F, M>(
    entries: &[EntryManifest],
    dest: &Path,
    opts: &MaterializeOptions,
    make_fetch: M,
) -> Result<BTreeMap<String, FileStat>, FsError>
where
    F: Fetch,
    M: Fn() -> Result<F, FsError> + Sync,
{
    validate(entries)?;
    if !std::fs::symlink_metadata(dest)?.is_dir() {
        return Err(bad(format!("{} is not a directory", dest.display())));
    }
    let mut files: Vec<(&str, &EntryManifest)> = Vec::new();
    let mut links: Vec<(&str, &EntryManifest)> = Vec::new();
    let mut exec: HashSet<&str> = HashSet::new();
    let mut dirs: Vec<String> = Vec::new();
    for e in entries {
        let (k, p) = classify(&e.path)?;
        match k {
            Kind::File => files.push((p, e)),
            Kind::Exec => {
                exec.insert(p);
            }
            Kind::Link => links.push((p, e)),
            Kind::Dir => dirs.push(p.to_owned()),
        }
        dirs.extend(ancestors(p).map(str::to_owned));
    }
    dirs.sort_by_key(|d| (d.matches('/').count(), d.clone()));
    dirs.dedup();
    for d in &dirs {
        let path = dest.join(d);
        match std::fs::symlink_metadata(&path) {
            Ok(m) if m.is_dir() => {}
            Ok(_) => return Err(bad(format!("{} exists and is not a directory", path.display()))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir(&path)?;
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))?;
                chown(&path, opts.owner)?;
            }
            Err(e) => return Err(e.into()),
        }
    }
    // Path order, in one run per worker: files that are read together (a directory) then lie together on disk.
    files.sort_by_key(|(p, _)| *p);
    let jobs = opts.jobs.max(1);
    let results: Vec<Result<BTreeMap<String, FileStat>, FsError>> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..jobs)
            .map(|w| {
                let run = files.len().div_ceil(jobs).max(1);
                let part: Vec<&(&str, &EntryManifest)> = files.iter().skip(w * run).take(run).collect();
                let (exec, make_fetch) = (&exec, &make_fetch);
                s.spawn(move || -> Result<BTreeMap<String, FileStat>, FsError> {
                    let mut stats = BTreeMap::new();
                    if part.is_empty() {
                        return Ok(stats);
                    }
                    let mut fetch = make_fetch()?;
                    let mut i = 0;
                    while i < part.len() {
                        let (mut j, mut bytes) = (i, 0u64);
                        while j < part.len() && (j == i || bytes + part[j].1.size <= opts.batch_bytes) {
                            bytes += part[j].1.size;
                            j += 1;
                        }
                        let todo: Vec<&&(&str, &EntryManifest)> = part[i..j]
                            .iter()
                            .filter(|(p, _)| !(opts.skip_existing && std::fs::symlink_metadata(dest.join(p)).is_ok()))
                            .collect();
                        let mut want: Vec<Addr> = todo.iter().flat_map(|(_, e)| e.chunks.iter().cloned()).collect();
                        want.sort();
                        want.dedup();
                        let got = if want.is_empty() { HashMap::new() } else { fetch.fetch(&want)? };
                        for (p, e) in todo {
                            let path = dest.join(p);
                            let mode = if exec.contains(p) { 0o755 } else { 0o644 };
                            let mut f = std::fs::OpenOptions::new()
                                .write(true)
                                .create(true)
                                .truncate(true)
                                .mode(mode)
                                .custom_flags(libc_o_nofollow())
                                .open(&path)?;
                            let mut written = 0u64;
                            for c in &e.chunks {
                                let b = got.get(c).ok_or_else(|| FsError::NotFound(format!("chunk {c}")))?;
                                f.write_all(b)?;
                                written += b.len() as u64;
                            }
                            if written != e.size {
                                return Err(FsError::Corrupt(format!("{p}: wrote {written} of {} bytes", e.size)));
                            }
                            f.set_permissions(std::fs::Permissions::from_mode(mode))?;
                            drop(f);
                            chown(&path, opts.owner)?;
                            stats.insert(p.to_string(), FileStat::of(&std::fs::symlink_metadata(&path)?));
                        }
                        i = j;
                    }
                    Ok(stats)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let mut stats = BTreeMap::new();
    for r in results {
        stats.extend(r?);
    }
    if !links.is_empty() {
        use std::os::unix::ffi::OsStrExt;
        let mut want: Vec<Addr> = links.iter().flat_map(|(_, e)| e.chunks.iter().cloned()).collect();
        want.sort();
        want.dedup();
        let got = make_fetch()?.fetch(&want)?;
        for (p, e) in links {
            let path = dest.join(p);
            let target: Vec<u8> = e.chunks.iter().map(|c| got.get(c).cloned().ok_or_else(|| FsError::NotFound(format!("chunk {c}")))).collect::<Result<Vec<_>, _>>()?.concat();
            match std::fs::symlink_metadata(&path) {
                Ok(_) if opts.skip_existing => continue,
                Ok(m) if m.is_dir() => return Err(bad(format!("{} is a directory", path.display()))),
                Ok(_) => std::fs::remove_file(&path)?,
                Err(_) => {}
            }
            std::os::unix::fs::symlink(std::ffi::OsStr::from_bytes(&target), &path)?;
            chown(&path, opts.owner)?;
        }
    }
    Ok(stats)
}

/// O_NOFOLLOW: Linux 0o400000, macOS and the BSDs 0x100.
fn libc_o_nofollow() -> i32 {
    if cfg!(target_os = "linux") {
        0o400000
    } else {
        0x0100
    }
}

/// Bounds a seal checks before it stores anything: the number of walked entries and the logical bytes of files.
#[derive(Clone, Copy, Debug)]
pub struct SealLimits {
    pub max_entries: usize,
    pub max_bytes: u64,
}

impl SealLimits {
    pub const NONE: SealLimits = SealLimits { max_entries: usize::MAX, max_bytes: u64::MAX };
}

/// One sealed regular file: its logical path, size and whole-file SHA-256 (hex).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SealedFile {
    pub path: String,
    pub size: u64,
    pub sha256: String,
}

/// A file as the last seal of a tree read it. The same inode with the same size, modification time and change time
/// holds the same bytes.
#[derive(Serialize, Deserialize)]
struct Seen {
    stamp: [i64; 5],
    sha256: String,
    chunks: Vec<Addr>,
}

fn stamp(m: &std::fs::Metadata) -> [i64; 5] {
    [m.len() as i64, m.mtime(), m.mtime_nsec(), m.ctime(), m.ctime_nsec()]
}

/// What the last seal of one directory read, so the next one does not read unchanged files again. A host seals
/// trees that untrusted code writes, so an entry must not outlive its bytes. Unprivileged code cannot set a file's
/// change time, which leaves two ways to a stale entry, both closed here: a write through a memory mapping moves
/// no time while its page is still dirty, so a file is written back before it is recorded (the next write then
/// faults and moves it); and times are coarse, so a file changed within a second of the seal is not recorded.
///
/// Assumed: no `write()` or pinned-page I/O is in flight. Linux moves the times before the data lands, so a write that
/// stalled across a seal would leave that seal's entry looking current. A host that stops its writers first has this.
/// Model: proofs/prove_stat_cache.py.
struct StatCache {
    file: PathBuf,
    dev: u64,
    started: i64,
    old: HashMap<u64, Seen>,
}

impl StatCache {
    /// None where that does not hold: only ext4, xfs and btrfs are trusted (tmpfs never moves a mapped file's times).
    #[cfg(target_os = "linux")]
    fn open(store: &NodusStore, root: &Path) -> Option<StatCache> {
        use sha2::{Digest, Sha256};
        use std::os::fd::AsRawFd;
        let root = std::fs::canonicalize(root).ok()?;
        let dir = std::fs::File::open(&root).ok()?;
        // SAFETY: both calls take an open descriptor, and `fs` is a plain struct that fstatfs fills.
        let mut fs: libc::statfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstatfs(dir.as_raw_fd(), &mut fs) } != 0
            || !matches!(fs.f_type as u64, 0xEF53 | 0x5846_5342 | 0x9123_683E)
        {
            return None;
        }
        let started = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).ok()?.as_secs() as i64;
        let name = chunk::hex(&Sha256::digest(root.as_os_str().as_encoded_bytes()));
        let file = store.cfg.root.join(STAT_CACHE).join(name);
        let old = std::fs::read(&file).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
        Some(StatCache { file, dev: dir.metadata().ok()?.dev(), started, old })
    }

    #[cfg(not(target_os = "linux"))]
    fn open(_: &NodusStore, _: &Path) -> Option<StatCache> {
        None
    }

    /// Whether this file may be recorded: on the same filesystem, and not changed too recently to tell apart.
    fn records(&self, m: &std::fs::Metadata) -> bool {
        m.is_file() && m.dev() == self.dev && m.ctime() < self.started - 1
    }

    /// Write this one file's dirty pages back, which also write-protects any mapping of them.
    #[cfg(target_os = "linux")]
    fn write_back(path: &Path) -> std::io::Result<()> {
        use std::os::fd::AsRawFd;
        let f = std::fs::File::open(path)?;
        let all = libc::SYNC_FILE_RANGE_WAIT_BEFORE | libc::SYNC_FILE_RANGE_WRITE | libc::SYNC_FILE_RANGE_WAIT_AFTER;
        // SAFETY: an open descriptor; offset and length zero mean the whole file.
        match unsafe { libc::sync_file_range(f.as_raw_fd(), 0, 0, all) } {
            0 => Ok(()),
            _ => Err(std::io::Error::last_os_error()),
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn write_back(_: &Path) -> std::io::Result<()> {
        Ok(())
    }

    /// Best effort: without the file, the next seal reads everything.
    fn save(&self, seen: &HashMap<u64, Seen>) {
        let Some(dir) = self.file.parent() else { return };
        let tmp = self.file.with_extension(format!("tmp{}", std::process::id()));
        let written = std::fs::create_dir_all(dir)
            .and_then(|()| std::fs::write(&tmp, serde_json::to_vec(seen)?))
            .and_then(|()| std::fs::rename(&tmp, &self.file));
        if written.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
    }
}

/// Seal the tree under `root` into a layer in `store`, within `limits`. The entry count and the stat sizes are
/// checked before any data is read, and the bytes actually read are checked again, so a tree that grows while it
/// is sealed cannot exceed the limit. Returns the layer and every regular file with its SHA-256.
pub fn seal_tree_checked(store: &NodusStore, root: &Path, limits: SealLimits) -> Result<(LayerId, Vec<SealedFile>), FsError> {
    let (layer, files, _) = seal(store, root, limits, true)?;
    Ok((layer, files))
}

/// Also returns how many entries `walk` left out. With `remember`, reads only what changed since the last such seal.
fn seal(
    store: &NodusStore,
    root: &Path,
    limits: SealLimits,
    remember: bool,
) -> Result<(LayerId, Vec<SealedFile>, u64), FsError> {
    use sha2::{Digest, Sha256};
    let cache = if remember { StatCache::open(store, root) } else { None };
    let (found, skipped) = walk(root, &[String::new()])?;
    if found.len() > limits.max_entries {
        return Err(bad(format!("tree has {} entries, over the limit of {}", found.len(), limits.max_entries)));
    }
    let stat_bytes: u64 = found.iter().map(|f| if let Found::File { stat, .. } = f { stat.size } else { 0 }).sum();
    if stat_bytes > limits.max_bytes {
        return Err(bad(format!("tree has {stat_bytes} bytes, over the limit of {}", limits.max_bytes)));
    }
    // Reading and hashing is what a seal costs, and one file does not depend on another: one worker a core.
    let jobs = std::thread::available_parallelism().map_or(1, |n| n.get()).min(8);
    let (next, read) = (AtomicUsize::new(0), AtomicU64::new(0));
    type Part = (Vec<EntryManifest>, Vec<SealedFile>, Vec<(u64, Seen)>);
    let one = || -> Result<Part, FsError> {
        let (mut entries, mut files, mut seen) = (Vec::new(), Vec::new(), Vec::new());
        while let Some(f) = found.get(next.fetch_add(1, Ordering::Relaxed)) {
            match f {
                Found::File { logical, path, exec, .. } => {
                    if *exec {
                        entries.push(mark(EXEC, logical));
                    }
                    let mut meta = std::fs::symlink_metadata(path).map_err(|e| named(path, e))?;
                    let cache = cache.as_ref().filter(|c| c.records(&meta));
                    let hit = cache
                        .and_then(|c| c.old.get(&meta.ino()))
                        .filter(|s| s.stamp == stamp(&meta) && s.chunks.iter().all(|a| store.has_chunk(a)));
                    let mut record = hit.is_some();
                    let data = match hit {
                        Some(_) => None,
                        None => {
                            // Written back, then looked at, then read: a later change moves the time past this one.
                            if let Some(c) = cache {
                                if StatCache::write_back(path).is_ok() {
                                    meta = std::fs::symlink_metadata(path).map_err(|e| named(path, e))?;
                                    record = c.records(&meta);
                                }
                            }
                            Some(std::fs::read(path).map_err(|e| named(path, e))?)
                        }
                    };
                    let size = data.as_ref().map_or(meta.len(), |d| d.len() as u64);
                    if read.fetch_add(size, Ordering::Relaxed) + size > limits.max_bytes {
                        return Err(bad(format!("tree grew past the limit of {} bytes while sealing", limits.max_bytes)));
                    }
                    let (chunks, sha256) = match (hit, &data) {
                        (Some(s), _) => (s.chunks.clone(), s.sha256.clone()),
                        (None, Some(d)) => (store.put_chunks(&tree_chunks(d))?, chunk::hex(&Sha256::digest(d))),
                        (None, None) => unreachable!("a file is read unless the cache has it"),
                    };
                    if record {
                        seen.push((meta.ino(), Seen { stamp: stamp(&meta), sha256: sha256.clone(), chunks: chunks.clone() }));
                    }
                    files.push(SealedFile { path: logical.clone(), size, sha256 });
                    entries.push(EntryManifest { path: logical.clone(), chunks, size });
                }
                Found::Link { logical, target } => {
                    let chunks = store.put_chunks(&[target])?;
                    entries.push(EntryManifest { path: format!("{LINK}{logical}"), chunks, size: target.len() as u64 });
                }
                Found::EmptyDir { logical } => entries.push(mark(DIR, logical)),
            }
        }
        Ok((entries, files, seen))
    };
    let parts: Vec<Result<Part, FsError>> = std::thread::scope(|s| {
        let workers: Vec<_> = (0..jobs).map(|_| s.spawn(one)).collect();
        workers.into_iter().map(|w| w.join().unwrap_or_else(|e| std::panic::resume_unwind(e))).collect()
    });
    let (mut entries, mut files, mut seen) = (Vec::new(), Vec::new(), HashMap::new());
    for part in parts {
        let (e, f, s) = part?;
        entries.extend(e);
        files.extend(f);
        seen.extend(s);
    }
    validate(&entries)?;
    files.sort_by(|a, b| a.path.cmp(&b.path));
    let layer = store.seal_entries(entries, true)?;
    // Only once the chunks it names are stored and synced.
    if let Some(c) = &cache {
        c.save(&seen);
    }
    Ok((layer, files, skipped))
}

/// Seal the tree under `root` into a layer in `store`.
pub fn seal_tree(store: &NodusStore, root: &Path) -> Result<LayerId, FsError> {
    Ok(seal(store, root, SealLimits::NONE, true)?.0)
}

/// `seal_tree` of a repository that may be in use, and the number of entries it could not hold. Every file is read.
/// One that is removed while this reads (git packs loose objects in the background) starts the walk over.
pub fn seal_tree_counted(store: &NodusStore, root: &Path) -> Result<(LayerId, u64), FsError> {
    let mut left = 3;
    loop {
        match seal(store, root, SealLimits::NONE, false) {
            Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound && left > 0 => left -= 1,
            r => return r.map(|(layer, _, skipped)| (layer, skipped)),
        }
    }
}

/// Write a sealed tree from `store` under `dest`.
pub fn materialize_layer(
    store: &NodusStore,
    layer: &LayerId,
    dest: &Path,
    opts: &MaterializeOptions,
) -> Result<BTreeMap<String, FileStat>, FsError> {
    let m = store.manifest_for(layer)?;
    materialize(&m.entries, dest, opts, || Ok(StoreFetch(store)))
}
