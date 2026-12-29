// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The Linux FUSE mount: a read-write copy-on-write view of a POSIX tree layer.
//!
//! The namespace (directories, names, hard links, symlinks, the executable bit, times) lives in memory as an inode
//! table built from the layer's manifest. A file nobody has written is read straight from its NodusFS chunks
//! (RAM-first, shared by every mount of the layer). The first write, truncate or `O_TRUNC` open copies the file up
//! into the upper directory on local disk, so writes run at disk speed. On unmount the tree is sealed into a new
//! layer (written to `layer_out`) and, if asked, published onto a namespace head as a diff against the base.
//!
//! Like a POSIX tree layer, the mount keeps the executable bit, symlinks, empty directories and hard links within
//! the mount, not owners or other mode bits: every inode belongs to the mounting user. Times are kept while mounted
//! and not sealed.

use crate::chunk;
use crate::layer::EntryManifest;
use crate::posix::{self, Kind};
use crate::store::NodusStore;
use crate::{Addr, FsError, LayerId};
use fuser::{
    Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo, LockOwner, Mode, OpenFlags,
    RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs,
    ReplyWrite, Request, SetAttr, TimeOrNow, WriteFlags,
};
use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::fs::File;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

// Every change to the tree goes through this mount, so the kernel may cache entries and attributes for long.
const TTL: Duration = Duration::from_secs(3600);
const O_ACCMODE: i32 = 3;
const O_TRUNC: i32 = 0o1000;
const ROOT: u64 = 1;

enum Data {
    Lower { chunks: Vec<Addr>, size: u64 },
    Upper { path: PathBuf, size: u64 },
}

enum Body {
    Dir { entries: BTreeMap<String, u64>, parent: u64 },
    File { data: Data, exec: bool },
    Link(Vec<u8>),
}

struct Node {
    body: Body,
    nlink: u32,
    open: u32,
    mtime: SystemTime,
    ctime: SystemTime,
}

struct State {
    nodes: HashMap<u64, Node>,
    next_ino: u64,
    next_fh: u64,
    handles: HashMap<u64, (u64, Option<Arc<File>>)>,
}

/// What happens to the tree on unmount.
pub struct Commit {
    /// Write the sealed layer id here.
    pub layer_out: Option<PathBuf>,
    /// Publish the changes since the base onto this namespace head.
    pub publish_ns: Option<String>,
}

pub struct MountFs {
    store: Arc<NodusStore>,
    upper: PathBuf,
    uid: u32,
    gid: u32,
    base: Vec<EntryManifest>,
    commit: Commit,
    st: Mutex<State>,
}

fn e(err: FsError) -> Errno {
    match err {
        FsError::NotFound(_) => Errno::ENOENT,
        FsError::Io(io) => Errno::from(io),
        _ => Errno::EIO,
    }
}

impl MountFs {
    /// Build the inode table from a layer (or an empty tree). `upper` must be an empty or new directory on local disk.
    pub fn new(store: Arc<NodusStore>, layer: Option<&LayerId>, upper: &Path, commit: Commit) -> Result<MountFs, FsError> {
        std::fs::create_dir_all(upper)?;
        let base = match layer {
            Some(l) => store.manifest_for(l)?.entries.clone(),
            None => Vec::new(),
        };
        posix::validate(&base)?;
        let now = SystemTime::now();
        let mut st = State { nodes: HashMap::new(), next_ino: ROOT + 1, next_fh: 1, handles: HashMap::new() };
        st.nodes.insert(ROOT, Node { body: Body::Dir { entries: BTreeMap::new(), parent: ROOT }, nlink: 2, open: 0, mtime: now, ctime: now });
        let mut exec = std::collections::HashSet::new();
        let mut order: Vec<(&str, &EntryManifest, Kind)> = Vec::new();
        for en in &base {
            let (k, p) = posix::classify(&en.path)?;
            if k == Kind::Exec {
                exec.insert(p.to_owned());
            } else {
                order.push((p, en, k));
            }
        }
        for (p, en, k) in order {
            let parent = st.ensure_dirs(p, now);
            let name = p.rsplit('/').next().unwrap().to_owned();
            let body = match k {
                Kind::File => Body::File { data: Data::Lower { chunks: en.chunks.clone(), size: en.size }, exec: exec.contains(p) },
                Kind::Link => {
                    let mut target = Vec::new();
                    for c in &en.chunks {
                        target.extend_from_slice(&store.get_chunk(c)?);
                    }
                    Body::Link(target)
                }
                _ => Body::Dir { entries: BTreeMap::new(), parent },
            };
            if let Body::Dir { .. } = body {
                st.ensure_dirs(&format!("{p}/x"), now);
                continue;
            }
            let ino = st.alloc(body, now);
            st.dir_mut(parent).unwrap().insert(name, ino);
        }
        Ok(MountFs { store, upper: upper.to_path_buf(), uid: mount_uid(), gid: mount_gid(), base, commit, st: Mutex::new(st) })
    }

    fn attr(&self, ino: u64, n: &Node) -> FileAttr {
        let (kind, size, perm) = match &n.body {
            Body::Dir { .. } => (FileType::Directory, 4096, 0o755),
            Body::File { data, exec } => {
                let size = match data {
                    Data::Lower { size, .. } | Data::Upper { size, .. } => *size,
                };
                (FileType::RegularFile, size, if *exec { 0o755 } else { 0o644 })
            }
            Body::Link(t) => (FileType::Symlink, t.len() as u64, 0o777),
        };
        FileAttr {
            ino: INodeNo(ino),
            size,
            blocks: size.div_ceil(512),
            atime: n.mtime,
            mtime: n.mtime,
            ctime: n.ctime,
            crtime: n.ctime,
            kind,
            perm,
            nlink: n.nlink,
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    /// Copy a lower file into the upper directory (or start it empty when `empty`), so it can be written.
    fn copy_up(&self, st: &mut State, ino: u64, empty: bool) -> Result<(), Errno> {
        let (chunks, size) = match st.nodes.get(&ino).map(|n| &n.body) {
            Some(Body::File { data: Data::Lower { chunks, size }, .. }) => (chunks.clone(), *size),
            Some(Body::File { .. }) => return Ok(()),
            _ => return Err(Errno::EISDIR),
        };
        let path = self.upper.join(ino.to_string());
        let f = File::create(&path).map_err(Errno::from)?;
        let mut written = 0u64;
        if !empty {
            for c in &chunks {
                let b = self.store.get_chunk(c).map_err(e)?;
                f.write_all_at(&b, written).map_err(Errno::from)?;
                written += b.len() as u64;
            }
            if written != size {
                return Err(Errno::EIO);
            }
        }
        if let Some(Node { body: Body::File { data, .. }, .. }) = st.nodes.get_mut(&ino) {
            *data = Data::Upper { path, size: written };
        }
        Ok(())
    }

    /// Read `len` bytes at `off` from a lower file's chunks. Tree layers cut at fixed 64 KiB, so only the chunks
    /// that cover the range are fetched; any other cut is read whole.
    fn read_lower(&self, chunks: &[Addr], size: u64, off: u64, len: usize) -> Result<Vec<u8>, Errno> {
        if off >= size {
            return Ok(Vec::new());
        }
        let end = (off + len as u64).min(size);
        let cs = chunk::CHUNK_SIZE as u64;
        let (first, mut base, take) = if chunks.len() as u64 == size.div_ceil(cs) {
            (off / cs, (off / cs) * cs, ((end - 1) / cs) - (off / cs) + 1)
        } else {
            (0, 0, chunks.len() as u64)
        };
        let mut out = Vec::with_capacity((end - off) as usize);
        for c in chunks.iter().skip(first as usize).take(take as usize) {
            let b = self.store.get_chunk(c).map_err(e)?;
            let (lo, hi) = (base, base + b.len() as u64);
            if hi > off && lo < end {
                out.extend_from_slice(&b[(off.max(lo) - lo) as usize..(end.min(hi) - lo) as usize]);
            }
            base = hi;
            if base >= end {
                break;
            }
        }
        Ok(out)
    }

    fn release_if_gone(&self, st: &mut State, ino: u64) {
        let gone = st.nodes.get(&ino).is_some_and(|n| n.nlink == 0 && n.open == 0);
        if gone {
            if let Some(Node { body: Body::File { data: Data::Upper { path, .. }, .. }, .. }) = st.nodes.remove(&ino) {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    /// The tree as entries, storing upper files' chunks.
    fn seal(&self) -> Result<Vec<EntryManifest>, FsError> {
        let st = self.st.lock().unwrap();
        let mut out = Vec::new();
        let mut stack = vec![(ROOT, String::new())];
        while let Some((dir, prefix)) = stack.pop() {
            let Some(Node { body: Body::Dir { entries, .. }, .. }) = st.nodes.get(&dir) else { continue };
            if entries.is_empty() && !prefix.is_empty() {
                out.push(EntryManifest { path: format!("{}{prefix}", posix::DIR), chunks: vec![], size: 0 });
            }
            for (name, ino) in entries {
                let p = if prefix.is_empty() { name.clone() } else { format!("{prefix}/{name}") };
                match &st.nodes[ino].body {
                    Body::Dir { .. } => stack.push((*ino, p)),
                    Body::Link(t) => {
                        let chunks = self.store.put_chunks(&[t])?;
                        out.push(EntryManifest { path: format!("{}{p}", posix::LINK), chunks, size: t.len() as u64 });
                    }
                    Body::File { data, exec } => {
                        if *exec {
                            out.push(EntryManifest { path: format!("{}{p}", posix::EXEC), chunks: vec![], size: 0 });
                        }
                        let (chunks, size) = match data {
                            Data::Lower { chunks, size } => (chunks.clone(), *size),
                            Data::Upper { path, .. } => {
                                let bytes = std::fs::read(path)?;
                                (self.store.put_chunks(&posix::tree_chunks(&bytes))?, bytes.len() as u64)
                            }
                        };
                        out.push(EntryManifest { path: p, chunks, size });
                    }
                }
            }
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    fn finish(&self) -> Result<(), FsError> {
        let entries = self.seal()?;
        posix::validate(&entries)?;
        let (upserts, deletes) = posix::diff(&entries, &self.base, &[String::new()]);
        let layer = self.store.seal_entries(entries, true)?;
        if let Some(out) = &self.commit.layer_out {
            std::fs::write(out, format!("{layer}\n"))?;
        }
        if let Some(ns) = &self.commit.publish_ns {
            self.store.publish_tree(ns, upserts, &deletes, u64::MAX)?;
        }
        Ok(())
    }
}

fn mount_uid() -> u32 {
    std::fs::metadata("/proc/self").map(|m| std::os::unix::fs::MetadataExt::uid(&m)).unwrap_or(0)
}

fn mount_gid() -> u32 {
    std::fs::metadata("/proc/self").map(|m| std::os::unix::fs::MetadataExt::gid(&m)).unwrap_or(0)
}

impl State {
    fn alloc(&mut self, body: Body, now: SystemTime) -> u64 {
        let ino = self.next_ino;
        self.next_ino += 1;
        let nlink = if matches!(body, Body::Dir { .. }) { 2 } else { 1 };
        self.nodes.insert(ino, Node { body, nlink, open: 0, mtime: now, ctime: now });
        ino
    }

    fn dir_mut(&mut self, ino: u64) -> Option<&mut BTreeMap<String, u64>> {
        match self.nodes.get_mut(&ino).map(|n| &mut n.body) {
            Some(Body::Dir { entries, .. }) => Some(entries),
            _ => None,
        }
    }

    fn lookup(&self, parent: u64, name: &str) -> Option<u64> {
        match self.nodes.get(&parent).map(|n| &n.body) {
            Some(Body::Dir { entries, .. }) => entries.get(name).copied(),
            _ => None,
        }
    }

    /// Create the directories above `p` (a validated logical path) and return the parent's inode.
    fn ensure_dirs(&mut self, p: &str, now: SystemTime) -> u64 {
        let mut cur = ROOT;
        let parts: Vec<&str> = p.split('/').collect();
        for part in &parts[..parts.len() - 1] {
            cur = match self.lookup(cur, part) {
                Some(i) => i,
                None => {
                    let i = self.alloc(Body::Dir { entries: BTreeMap::new(), parent: cur }, now);
                    self.dir_mut(cur).unwrap().insert((*part).to_owned(), i);
                    self.nodes.get_mut(&cur).unwrap().nlink += 1;
                    i
                }
            };
        }
        cur
    }
}

fn name_of(name: &OsStr) -> Result<String, Errno> {
    let s = std::str::from_utf8(name.as_bytes()).map_err(|_| Errno::EINVAL)?;
    if s.is_empty() || s.contains('/') || s == "." || s == ".." || s.len() > 255 {
        return Err(Errno::EINVAL);
    }
    Ok(s.to_owned())
}

impl Filesystem for MountFs {
    fn init(&mut self, _req: &Request, config: &mut fuser::KernelConfig) -> std::io::Result<()> {
        use fuser::InitFlags as I;
        // Each capability is taken only if the kernel offers it; the mount works without any of them.
        for cap in [I::FUSE_ASYNC_READ, I::FUSE_BIG_WRITES, I::FUSE_PARALLEL_DIROPS, I::FUSE_CACHE_SYMLINKS, I::FUSE_WRITEBACK_CACHE] {
            let _ = config.add_capabilities(cap);
        }
        let _ = config.set_max_write(1 << 20);
        let _ = config.set_max_readahead(1 << 20);
        let _ = config.set_max_background(64);
        Ok(())
    }

    fn destroy(&self) {
        if let Err(err) = self.finish() {
            eprintln!("nodusfs mount: commit failed: {err}");
        }
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let st = self.st.lock().unwrap();
        let Ok(name) = name_of(name) else { return reply.error(Errno::ENOENT) };
        match st.lookup(parent.0, &name) {
            Some(ino) => reply.entry(&TTL, &self.attr(ino, &st.nodes[&ino]), Generation(0)),
            None => reply.error(Errno::ENOENT),
        }
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        let st = self.st.lock().unwrap();
        match st.nodes.get(&ino.0) {
            Some(n) => reply.attr(&TTL, &self.attr(ino.0, n)),
            None => reply.error(Errno::ENOENT),
        }
    }

    fn setattr(&self, _req: &Request, ino: INodeNo, changes: SetAttr, _fh: Option<FileHandle>, _kill: bool, reply: ReplyAttr) {
        let mut st = self.st.lock().unwrap();
        if !st.nodes.contains_key(&ino.0) {
            return reply.error(Errno::ENOENT);
        }
        if let Some(size) = changes.size {
            if let Err(err) = self.copy_up(&mut st, ino.0, size == 0) {
                return reply.error(err);
            }
            if let Some(Node { body: Body::File { data: Data::Upper { path, size: s }, .. }, .. }) = st.nodes.get_mut(&ino.0) {
                if let Err(err) = std::fs::OpenOptions::new().write(true).open(&*path).and_then(|f| f.set_len(size)) {
                    return reply.error(Errno::from(err));
                }
                *s = size;
            }
        }
        let now = SystemTime::now();
        let n = st.nodes.get_mut(&ino.0).unwrap();
        if let (Some(mode), Body::File { exec, .. }) = (changes.mode, &mut n.body) {
            *exec = mode.bits() & 0o111 != 0;
        }
        match changes.mtime {
            Some(TimeOrNow::SpecificTime(t)) => n.mtime = t,
            Some(TimeOrNow::Now) => n.mtime = now,
            None if changes.size.is_some() => n.mtime = now,
            None => {}
        }
        n.ctime = now;
        reply.attr(&TTL, &self.attr(ino.0, n));
    }

    fn readlink(&self, _req: &Request, ino: INodeNo, reply: ReplyData) {
        let st = self.st.lock().unwrap();
        match st.nodes.get(&ino.0).map(|n| &n.body) {
            Some(Body::Link(t)) => reply.data(t),
            _ => reply.error(Errno::EINVAL),
        }
    }

    fn mkdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, _mode: Mode, _umask: Mode, _o: fuser::Owner, _s: &[fuser::SecurityContext<'_>], reply: ReplyEntry) {
        let mut st = self.st.lock().unwrap();
        let Ok(name) = name_of(name) else { return reply.error(Errno::EINVAL) };
        if st.dir_mut(parent.0).is_none() {
            return reply.error(Errno::ENOTDIR);
        }
        if st.lookup(parent.0, &name).is_some() {
            return reply.error(Errno::EEXIST);
        }
        let now = SystemTime::now();
        let ino = st.alloc(Body::Dir { entries: BTreeMap::new(), parent: parent.0 }, now);
        st.dir_mut(parent.0).unwrap().insert(name, ino);
        let p = st.nodes.get_mut(&parent.0).unwrap();
        p.nlink += 1;
        p.mtime = now;
        reply.entry(&TTL, &self.attr(ino, &st.nodes[&ino]), Generation(0));
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let mut st = self.st.lock().unwrap();
        let Ok(name) = name_of(name) else { return reply.error(Errno::ENOENT) };
        let Some(ino) = st.lookup(parent.0, &name) else { return reply.error(Errno::ENOENT) };
        if matches!(st.nodes[&ino].body, Body::Dir { .. }) {
            return reply.error(Errno::EISDIR);
        }
        st.dir_mut(parent.0).unwrap().remove(&name);
        let now = SystemTime::now();
        st.nodes.get_mut(&parent.0).unwrap().mtime = now;
        let n = st.nodes.get_mut(&ino).unwrap();
        n.nlink -= 1;
        n.ctime = now;
        self.release_if_gone(&mut st, ino);
        reply.ok();
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let mut st = self.st.lock().unwrap();
        let Ok(name) = name_of(name) else { return reply.error(Errno::ENOENT) };
        let Some(ino) = st.lookup(parent.0, &name) else { return reply.error(Errno::ENOENT) };
        match &st.nodes[&ino].body {
            Body::Dir { entries, .. } if entries.is_empty() => {}
            Body::Dir { .. } => return reply.error(Errno::ENOTEMPTY),
            _ => return reply.error(Errno::ENOTDIR),
        }
        st.dir_mut(parent.0).unwrap().remove(&name);
        st.nodes.remove(&ino);
        let p = st.nodes.get_mut(&parent.0).unwrap();
        p.nlink -= 1;
        p.mtime = SystemTime::now();
        reply.ok();
    }

    fn symlink(&self, _req: &Request, parent: INodeNo, link_name: &OsStr, target: &Path, _o: fuser::Owner, _s: &[fuser::SecurityContext<'_>], reply: ReplyEntry) {
        let mut st = self.st.lock().unwrap();
        let Ok(name) = name_of(link_name) else { return reply.error(Errno::EINVAL) };
        let t = target.as_os_str().as_bytes().to_vec();
        if t.is_empty() || t.len() > posix::MAX_PATH {
            return reply.error(Errno::ENAMETOOLONG);
        }
        if st.dir_mut(parent.0).is_none() {
            return reply.error(Errno::ENOTDIR);
        }
        if st.lookup(parent.0, &name).is_some() {
            return reply.error(Errno::EEXIST);
        }
        let ino = st.alloc(Body::Link(t), SystemTime::now());
        st.dir_mut(parent.0).unwrap().insert(name, ino);
        reply.entry(&TTL, &self.attr(ino, &st.nodes[&ino]), Generation(0));
    }

    fn rename(&self, _req: &Request, parent: INodeNo, name: &OsStr, newparent: INodeNo, newname: &OsStr, flags: RenameFlags, _o: Option<fuser::Owner>, reply: ReplyEmpty) {
        let mut st = self.st.lock().unwrap();
        let (Ok(name), Ok(newname)) = (name_of(name), name_of(newname)) else { return reply.error(Errno::EINVAL) };
        if flags.contains(RenameFlags::RENAME_EXCHANGE) || flags.contains(RenameFlags::RENAME_WHITEOUT) {
            return reply.error(Errno::EINVAL);
        }
        let Some(ino) = st.lookup(parent.0, &name) else { return reply.error(Errno::ENOENT) };
        if st.dir_mut(newparent.0).is_none() {
            return reply.error(Errno::ENOTDIR);
        }
        let moving_dir = matches!(st.nodes[&ino].body, Body::Dir { .. });
        if moving_dir {
            // A directory cannot move below itself.
            let mut cur = newparent.0;
            loop {
                if cur == ino {
                    return reply.error(Errno::EINVAL);
                }
                match &st.nodes[&cur].body {
                    Body::Dir { parent, .. } if cur != ROOT => cur = *parent,
                    _ => break,
                }
            }
        }
        if let Some(old) = st.lookup(newparent.0, &newname) {
            if old == ino {
                return reply.ok();
            }
            if flags.contains(RenameFlags::RENAME_NOREPLACE) {
                return reply.error(Errno::EEXIST);
            }
            match (&st.nodes[&old].body, moving_dir) {
                (Body::Dir { entries, .. }, true) if entries.is_empty() => {
                    st.nodes.remove(&old);
                    st.nodes.get_mut(&newparent.0).unwrap().nlink -= 1;
                }
                (Body::Dir { entries, .. }, true) if !entries.is_empty() => return reply.error(Errno::ENOTEMPTY),
                (Body::Dir { .. }, false) => return reply.error(Errno::EISDIR),
                (_, true) => return reply.error(Errno::ENOTDIR),
                _ => {
                    st.nodes.get_mut(&old).unwrap().nlink -= 1;
                    self.release_if_gone(&mut st, old);
                }
            }
            st.dir_mut(newparent.0).unwrap().remove(&newname);
        }
        st.dir_mut(parent.0).unwrap().remove(&name);
        st.dir_mut(newparent.0).unwrap().insert(newname, ino);
        let now = SystemTime::now();
        if moving_dir && parent.0 != newparent.0 {
            st.nodes.get_mut(&parent.0).unwrap().nlink -= 1;
            st.nodes.get_mut(&newparent.0).unwrap().nlink += 1;
            if let Body::Dir { parent: p, .. } = &mut st.nodes.get_mut(&ino).unwrap().body {
                *p = newparent.0;
            }
        }
        for d in [parent.0, newparent.0] {
            st.nodes.get_mut(&d).unwrap().mtime = now;
        }
        st.nodes.get_mut(&ino).unwrap().ctime = now;
        reply.ok();
    }

    fn link(&self, _req: &Request, ino: INodeNo, newparent: INodeNo, newname: &OsStr, reply: ReplyEntry) {
        let mut st = self.st.lock().unwrap();
        let Ok(name) = name_of(newname) else { return reply.error(Errno::EINVAL) };
        match st.nodes.get(&ino.0).map(|n| &n.body) {
            Some(Body::File { .. }) => {}
            Some(_) => return reply.error(Errno::EPERM),
            None => return reply.error(Errno::ENOENT),
        }
        if st.dir_mut(newparent.0).is_none() {
            return reply.error(Errno::ENOTDIR);
        }
        if st.lookup(newparent.0, &name).is_some() {
            return reply.error(Errno::EEXIST);
        }
        st.dir_mut(newparent.0).unwrap().insert(name, ino.0);
        let n = st.nodes.get_mut(&ino.0).unwrap();
        n.nlink += 1;
        n.ctime = SystemTime::now();
        reply.entry(&TTL, &self.attr(ino.0, &st.nodes[&ino.0]), Generation(0));
    }

    fn open(&self, _req: &Request, ino: INodeNo, flags: OpenFlags, _kill: bool, reply: ReplyOpen) {
        let mut st = self.st.lock().unwrap();
        let writing = flags.0 & O_ACCMODE != 0;
        let trunc = flags.0 & O_TRUNC != 0;
        match st.nodes.get(&ino.0).map(|n| &n.body) {
            Some(Body::File { .. }) => {}
            Some(Body::Dir { .. }) => return reply.error(Errno::EISDIR),
            _ => return reply.error(Errno::ENOENT),
        }
        if writing || trunc {
            if let Err(err) = self.copy_up(&mut st, ino.0, trunc) {
                return reply.error(err);
            }
        }
        let file = match &mut st.nodes.get_mut(&ino.0).unwrap().body {
            Body::File { data: Data::Upper { path, size }, .. } => {
                let f = match std::fs::OpenOptions::new().read(true).write(true).open(&*path) {
                    Ok(f) => f,
                    Err(err) => return reply.error(Errno::from(err)),
                };
                if trunc {
                    if let Err(err) = f.set_len(0) {
                        return reply.error(Errno::from(err));
                    }
                    *size = 0;
                }
                Some(Arc::new(f))
            }
            _ => None,
        };
        let fh = st.next_fh;
        st.next_fh += 1;
        st.handles.insert(fh, (ino.0, file));
        st.nodes.get_mut(&ino.0).unwrap().open += 1;
        reply.opened(FileHandle(fh), FopenFlags::FOPEN_KEEP_CACHE);
    }

    fn create(&self, _req: &Request, parent: INodeNo, name: &OsStr, mode: Mode, _umask: Mode, _flags: OpenFlags, _kill: bool, _o: fuser::Owner, _s: &[fuser::SecurityContext<'_>], reply: ReplyCreate) {
        let mut st = self.st.lock().unwrap();
        let Ok(name) = name_of(name) else { return reply.error(Errno::EINVAL) };
        if st.dir_mut(parent.0).is_none() {
            return reply.error(Errno::ENOTDIR);
        }
        if st.lookup(parent.0, &name).is_some() {
            return reply.error(Errno::EEXIST);
        }
        let now = SystemTime::now();
        let ino = st.next_ino;
        let path = self.upper.join(ino.to_string());
        let f = match std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(true).open(&path) {
            Ok(f) => f,
            Err(err) => return reply.error(Errno::from(err)),
        };
        let ino = st.alloc(Body::File { data: Data::Upper { path, size: 0 }, exec: mode.bits() & 0o111 != 0 }, now);
        st.dir_mut(parent.0).unwrap().insert(name, ino);
        st.nodes.get_mut(&parent.0).unwrap().mtime = now;
        let fh = st.next_fh;
        st.next_fh += 1;
        st.handles.insert(fh, (ino, Some(Arc::new(f))));
        st.nodes.get_mut(&ino).unwrap().open += 1;
        reply.created(&TTL, &self.attr(ino, &st.nodes[&ino]), Generation(0), FileHandle(fh), FopenFlags::FOPEN_KEEP_CACHE);
    }

    fn read(&self, _req: &Request, ino: INodeNo, fh: FileHandle, offset: u64, size: u32, _f: OpenFlags, _l: Option<LockOwner>, reply: ReplyData) {
        enum Src {
            Lower(Vec<Addr>, u64),
            Upper(Arc<File>, u64),
            Path(PathBuf, u64),
        }
        let src = {
            let st = self.st.lock().unwrap();
            let handle_file = st.handles.get(&fh.0).and_then(|(_, f)| f.clone());
            match (st.nodes.get(&ino.0).map(|n| &n.body), handle_file) {
                (Some(Body::File { data: Data::Upper { size, .. }, .. }), Some(f)) => Src::Upper(f, *size),
                (Some(Body::File { data: Data::Upper { path, size }, .. }), None) => Src::Path(path.clone(), *size),
                (Some(Body::File { data: Data::Lower { chunks, size }, .. }), _) => Src::Lower(chunks.clone(), *size),
                _ => return reply.error(Errno::EBADF),
            }
        };
        let read_file = |f: &File, total: u64| -> Result<Vec<u8>, Errno> {
            if offset >= total {
                return Ok(Vec::new());
            }
            let mut buf = vec![0u8; (total - offset).min(size as u64) as usize];
            let n = f.read_at(&mut buf, offset).map_err(Errno::from)?;
            buf.truncate(n);
            Ok(buf)
        };
        let out = match src {
            Src::Lower(chunks, total) => self.read_lower(&chunks, total, offset, size as usize),
            Src::Upper(f, total) => read_file(&f, total),
            Src::Path(p, total) => File::open(p).map_err(Errno::from).and_then(|f| read_file(&f, total)),
        };
        match out {
            Ok(b) => reply.data(&b),
            Err(err) => reply.error(err),
        }
    }

    fn write(&self, _req: &Request, ino: INodeNo, fh: FileHandle, offset: u64, data: &[u8], _w: WriteFlags, _f: OpenFlags, _l: Option<LockOwner>, reply: ReplyWrite) {
        let file = {
            let st = self.st.lock().unwrap();
            match st.handles.get(&fh.0) {
                Some((i, Some(f))) if *i == ino.0 => f.clone(),
                _ => return reply.error(Errno::EBADF),
            }
        };
        if let Err(err) = file.write_all_at(data, offset) {
            return reply.error(Errno::from(err));
        }
        let mut st = self.st.lock().unwrap();
        if let Some(n) = st.nodes.get_mut(&ino.0) {
            if let Body::File { data: Data::Upper { size, .. }, .. } = &mut n.body {
                *size = (*size).max(offset + data.len() as u64);
            }
            n.mtime = SystemTime::now();
        }
        reply.written(data.len() as u32);
    }

    fn flush(&self, _req: &Request, _ino: INodeNo, _fh: FileHandle, _l: LockOwner, reply: ReplyEmpty) {
        reply.ok();
    }

    fn fsync(&self, _req: &Request, _ino: INodeNo, _fh: FileHandle, _datasync: bool, reply: ReplyEmpty) {
        reply.ok();
    }

    fn release(&self, _req: &Request, _ino: INodeNo, fh: FileHandle, _f: OpenFlags, _l: Option<LockOwner>, _flush: bool, reply: ReplyEmpty) {
        let mut st = self.st.lock().unwrap();
        if let Some((ino, _)) = st.handles.remove(&fh.0) {
            if let Some(n) = st.nodes.get_mut(&ino) {
                n.open = n.open.saturating_sub(1);
            }
            self.release_if_gone(&mut st, ino);
        }
        reply.ok();
    }

    fn readdir(&self, _req: &Request, ino: INodeNo, _fh: FileHandle, offset: u64, mut reply: ReplyDirectory) {
        let st = self.st.lock().unwrap();
        let Some(Body::Dir { entries, parent }) = st.nodes.get(&ino.0).map(|n| &n.body) else {
            return reply.error(Errno::ENOTDIR);
        };
        let mut all: Vec<(u64, FileType, &str)> = vec![(ino.0, FileType::Directory, "."), (*parent, FileType::Directory, "..")];
        for (name, child) in entries {
            let kind = match st.nodes[child].body {
                Body::Dir { .. } => FileType::Directory,
                Body::File { .. } => FileType::RegularFile,
                Body::Link(_) => FileType::Symlink,
            };
            all.push((*child, kind, name.as_str()));
        }
        for (i, (child, kind, name)) in all.into_iter().enumerate().skip(offset as usize) {
            if reply.add(INodeNo(child), (i + 1) as u64, kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let files = self.st.lock().unwrap().nodes.len() as u64;
        reply.statfs(1 << 30, 1 << 29, 1 << 29, files, 1 << 24, 4096, 255, 4096);
    }

    fn access(&self, _req: &Request, _ino: INodeNo, _mask: fuser::AccessFlags, reply: ReplyEmpty) {
        reply.ok();
    }
}

/// Mount `layer` (or an empty tree) at `mountpoint` until it is unmounted, then commit. Blocks.
pub fn mount(fs: MountFs, mountpoint: &Path, threads: usize) -> std::io::Result<()> {
    let mut cfg = fuser::Config::default();
    cfg.mount_options = vec![fuser::MountOption::FSName("nodusfs".into()), fuser::MountOption::RW, fuser::MountOption::DefaultPermissions];
    cfg.n_threads = Some(threads.max(1));
    fuser::mount(fs, mountpoint, &cfg)
}
