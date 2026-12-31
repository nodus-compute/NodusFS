// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! Swarm forks (Linux): many agents over one shared tree, at native filesystem speed.
//!
//! `fork` writes a layer out once (`<store>/trees/`) and mounts a kernel overlayfs per agent over it, so reads and
//! writes never pass through user space and every agent shares one page cache. A later generation stacks only what
//! changed on the trees already written. `join` reads only the agents' upper directories and publishes a whole batch
//! as one head move, refusing whatever another agent changed first. Mounting needs root.

use crate::layer::{EntryManifest, LayerManifest};
use crate::posix::{self, MaterializeOptions};
use crate::store::NodusStore;
use crate::{FsError, LayerId};
use std::collections::{HashMap, HashSet};
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::ffi::CString;

/// Overlay layers stacked before a full tree is written again (overlayfs has its own, much higher, limit).
const MAX_STACK: usize = 16;

fn bad(msg: impl Into<String>) -> FsError {
    FsError::BadLayer(msg.into())
}

fn cstr(p: impl AsRef<std::ffi::OsStr>) -> Result<CString, FsError> {
    CString::new(p.as_ref().as_encoded_bytes()).map_err(|_| bad("path contains a NUL byte"))
}

fn check(ret: libc::c_int, what: &str) -> Result<(), FsError> {
    if ret == 0 {
        Ok(())
    } else {
        let e = std::io::Error::last_os_error();
        Err(bad(format!("{what}: {e}")))
    }
}

fn mount_overlay(options: &str, on: &Path) -> Result<(), FsError> {
    let (kind, options, on_c) = (c"overlay", cstr(options)?, cstr(on)?);
    // SAFETY: every pointer is a NUL-terminated string that outlives the call.
    let r = unsafe { libc::mount(kind.as_ptr(), on_c.as_ptr(), kind.as_ptr(), 0, options.as_ptr().cast()) };
    check(r, &format!("mount {}", on.display()))
}

fn unmount(on: &Path) -> Result<(), FsError> {
    let c = cstr(on)?;
    // SAFETY: `c` is a NUL-terminated string.
    check(unsafe { libc::umount2(c.as_ptr(), 0) }, &format!("unmount {}", on.display()))
}

/// Flush everything written on the filesystem that holds `path`.
fn sync_fs(path: &Path) -> Result<(), FsError> {
    let f = std::fs::File::open(path)?;
    // SAFETY: the descriptor is open for the duration of the call.
    check(unsafe { libc::syncfs(std::os::fd::AsRawFd::as_raw_fd(&f)) }, "syncfs")
}

fn suffix(owner: Option<(u32, u32)>) -> String {
    owner.map_or_else(|| "-self".to_owned(), |(u, g)| format!("-{u}-{g}"))
}

/// The lower directories already written for `layer`, topmost first. Needs no open store.
pub fn lowers(root: &Path, layer: &LayerId, owner: Option<(u32, u32)>) -> Option<Vec<PathBuf>> {
    let text = std::fs::read_to_string(root.join("trees").join(format!("{}{}.lowers", layer.0, suffix(owner)))).ok()?;
    let dirs: Vec<PathBuf> = text.lines().map(PathBuf::from).collect();
    (!dirs.is_empty() && dirs.iter().all(|d| d.is_dir())).then_some(dirs)
}

/// The shared read-only lower directories of `layer`, written on first use. After an earlier generation only the
/// difference is written and stacked on it; a stack that grows past `MAX_STACK` is written out whole again, with
/// unchanged files hard-linked. Agents never write here: overlayfs copies a file up first.
pub fn tree_for(
    store: &NodusStore,
    root: &Path,
    layer: &LayerId,
    owner: Option<(u32, u32)>,
) -> Result<Vec<PathBuf>, FsError> {
    if let Some(dirs) = lowers(root, layer, owner) {
        return Ok(dirs);
    }
    let trees = root.join("trees");
    std::fs::create_dir_all(&trees)?;
    // Only root (the mounter) reaches the shared files directly.
    std::fs::set_permissions(&trees, std::fs::Permissions::from_mode(0o700))?;
    let trees = trees.canonicalize()?;
    let suffix = suffix(owner);
    let dest = trees.join(format!("{}{suffix}", layer.0));
    let tmp = trees.join(format!(".tmp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let _ = std::fs::remove_dir_all(&dest);
    std::fs::create_dir(&tmp)?;
    set_owner(&tmp, owner)?;
    let manifest = store.manifest_for(layer)?;

    // Earlier generations, newest first.
    let mut earlier: Vec<(std::time::SystemTime, LayerId)> = std::fs::read_dir(&trees)?
        .filter_map(Result::ok)
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let id = name.strip_suffix(".lowers")?.strip_suffix(&suffix)?.to_owned();
            Some((e.metadata().ok()?.modified().ok()?, LayerId(id)))
        })
        .collect();
    earlier.sort_by_key(|a| std::cmp::Reverse(a.0));
    let stack = earlier.iter().find_map(|(_, id)| {
        let dirs = lowers(root, id, owner).filter(|d| d.len() < MAX_STACK)?;
        Some((store.manifest_for(id).ok()?, dirs))
    });

    // One writer: the tree is written once and read by every agent, and parallel writers spread its files over the
    // disk, which every later cold read pays for.
    let opts = MaterializeOptions { owner, skip_existing: true, jobs: 1, ..MaterializeOptions::default() };
    let mut dirs = vec![dest.clone()];
    match stack {
        Some((prev, below)) => {
            write_delta(store, &manifest, &prev, &tmp, &opts)?;
            dirs.extend(below);
        }
        None => {
            let full = earlier.iter().find(|(_, id)| lowers(root, id, owner).is_some_and(|d| d.len() == 1));
            if let Some((_, id)) = full {
                if let Ok(prev) = store.manifest_for(id) {
                    link_unchanged(&manifest, &prev, &trees.join(format!("{}{suffix}", id.0)), &tmp, owner)?;
                }
            }
            // Writes what the links did not provide.
            posix::materialize(&manifest.entries, &tmp, &opts, || Ok(posix::StoreFetch(store)))?;
        }
    }
    std::fs::rename(&tmp, &dest)?;
    // The list is what makes the tree visible, so the files must be on disk first.
    sync_fs(&trees)?;
    let list: String = dirs.iter().map(|d| format!("{}\n", d.display())).collect();
    let tmp_list = trees.join(format!(".list-{}", std::process::id()));
    std::fs::write(&tmp_list, list)?;
    std::fs::rename(&tmp_list, trees.join(format!("{}{suffix}.lowers", layer.0)))?;
    Ok(dirs)
}

fn set_owner(dir: &Path, owner: Option<(u32, u32)>) -> Result<(), FsError> {
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755))?;
    if let Some((u, g)) = owner {
        std::os::unix::fs::lchown(dir, Some(u), Some(g))?;
    }
    Ok(())
}

/// Create the directories above logical path `p` under `base`.
fn parents(base: &Path, p: &str, made: &mut HashSet<PathBuf>, owner: Option<(u32, u32)>) -> Result<(), FsError> {
    let mut dir = base.to_path_buf();
    let mut parts: Vec<&str> = p.split('/').collect();
    parts.pop();
    for part in parts {
        dir.push(part);
        if made.insert(dir.clone()) && !dir.is_dir() {
            std::fs::create_dir(&dir)?;
            set_owner(&dir, owner)?;
        }
    }
    Ok(())
}

/// An overlay layer that turns `old` into `new`: changed entries written out, removed paths as whiteouts.
fn write_delta(
    store: &NodusStore,
    new: &LayerManifest,
    old: &LayerManifest,
    to: &Path,
    opts: &MaterializeOptions,
) -> Result<(), FsError> {
    // Logical paths that differ in content, kind or executable bit, and every path `new` has.
    let mut changed: HashSet<&str> = HashSet::new();
    let mut present: HashSet<&str> = HashSet::new();
    for e in &new.entries {
        let (_, p) = posix::classify(&e.path)?;
        present.extend(std::iter::successors(Some(p), |q| q.rsplit_once('/').map(|(a, _)| a)));
        if old.lookup(&e.path).is_none_or(|o| o.chunks != e.chunks || o.size != e.size) {
            changed.insert(p);
        }
    }
    let mut removed: HashSet<&str> = HashSet::new();
    for e in &old.entries {
        let (kind, p) = posix::classify(&e.path)?;
        if new.lookup(&e.path).is_none() {
            // Below a path that is now a file or symlink, the new entry already hides the old contents.
            let replaced = std::iter::successors(p.rsplit_once('/'), |(q, _)| q.rsplit_once('/'))
                .any(|(q, _)| new.lookup(q).is_some() || new.lookup(&format!("{}{q}", posix::LINK)).is_some());
            if replaced {
                continue;
            }
            if present.contains(p) {
                if kind == posix::Kind::Exec {
                    changed.insert(p);
                }
            } else {
                // The highest ancestor that is gone too: one whiteout hides everything below it.
                let mut top = p;
                while let Some((up, _)) = top.rsplit_once('/') {
                    if present.contains(up) {
                        break;
                    }
                    top = up;
                }
                removed.insert(top);
            }
        }
    }
    let entries: Vec<EntryManifest> = new
        .entries
        .iter()
        .filter(|e| posix::classify(&e.path).is_ok_and(|(_, p)| changed.contains(p)))
        .cloned()
        .collect();
    posix::materialize(&entries, to, opts, || Ok(posix::StoreFetch(store)))?;
    let mut made = HashSet::new();
    for p in removed {
        parents(to, p, &mut made, opts.owner)?;
        let c = cstr(to.join(p))?;
        // SAFETY: `c` is a NUL-terminated string.
        check(unsafe { libc::mknod(c.as_ptr(), libc::S_IFCHR, 0) }, &format!("whiteout {p}"))?;
    }
    Ok(())
}

fn link_unchanged(
    new: &LayerManifest,
    old: &LayerManifest,
    from: &Path,
    to: &Path,
    owner: Option<(u32, u32)>,
) -> Result<(), FsError> {
    let exec = |m: &LayerManifest, p: &str| m.lookup(&format!("{}{p}", posix::EXEC)).is_some();
    let mut made: HashSet<PathBuf> = HashSet::new();
    for e in &new.entries {
        let (kind, p) = posix::classify(&e.path)?;
        if kind != posix::Kind::File {
            continue;
        }
        let same = old.lookup(&e.path).is_some_and(|o| o.chunks == e.chunks && o.size == e.size);
        if !same || exec(new, p) != exec(old, p) {
            continue;
        }
        // `to` is a new private directory and every component was validated, so nothing here follows a symlink.
        let mut dir = to.to_path_buf();
        for part in p.split('/').rev().skip(1).collect::<Vec<_>>().into_iter().rev() {
            dir.push(part);
            if made.insert(dir.clone()) {
                std::fs::create_dir(&dir)?;
                std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755))?;
                if let Some((u, g)) = owner {
                    std::os::unix::fs::lchown(&dir, Some(u), Some(g))?;
                }
            }
        }
        std::fs::hard_link(from.join(p), to.join(p))?;
    }
    Ok(())
}

fn record_path(root: &Path, dir: &Path) -> PathBuf {
    root.join("forks").join(crate::chunk::addr_of(dir.as_os_str().as_encoded_bytes()))
}

/// Mount one agent view in each of `dirs` over `lower` (topmost first): the agent works in `<dir>/merged`.
pub fn mount_forks(
    root: &Path,
    layer: &LayerId,
    ns: &str,
    lower: &[PathBuf],
    dirs: &[PathBuf],
    owner: Option<(u32, u32)>,
) -> Result<(), FsError> {
    std::fs::create_dir_all(root.join("forks"))?;
    for dir in dirs {
        std::fs::create_dir_all(dir)?;
        let dir = dir.canonicalize()?;
        let (upper, work, merged) = (dir.join("upper"), dir.join("work"), dir.join("merged"));
        for d in [&upper, &work, &merged] {
            std::fs::create_dir(d)?;
        }
        // The merged root takes its owner and mode from the upper directory.
        set_owner(&upper, owner)?;
        if lower.iter().chain([&upper, &work]).any(|p| p.to_string_lossy().contains([',', ':'])) {
            return Err(bad("overlayfs paths cannot contain ',' or ':'"));
        }
        let lowerdir: Vec<String> = lower.iter().map(|p| p.display().to_string()).collect();
        // `redirect_dir`, `metacopy` and `index` off keep the upper directory self-contained.
        let options = format!(
            "lowerdir={},upperdir={},workdir={},redirect_dir=off,metacopy=off,index=off",
            lowerdir.join(":"),
            upper.display(),
            work.display()
        );
        let record = serde_json::json!({ "layer": layer.0, "ns": ns, "owner": owner });
        std::fs::write(dir.join("fork.json"), record.to_string())?;
        // What `join` trusts, and what keeps gc from removing the layer and its trees while the fork exists.
        std::fs::write(record_path(root, &dir), format!("{}\n{}\n{record}\n", layer.0, dir.display()))?;
        mount_overlay(&options, &merged)?;
    }
    Ok(())
}

type Record = (LayerId, String, Option<(u32, u32)>);

/// The store's own record of the fork at `dir`. `<dir>/fork.json` is only a marker: whoever can write the parent of
/// `dir` could forge it.
fn record(root: &Path, dir: &Path) -> Result<Record, FsError> {
    let not_a_fork = || bad(format!("{}: not a fork", dir.display()));
    let text = std::fs::read_to_string(record_path(root, &dir.canonicalize()?)).map_err(|_| not_a_fork())?;
    let v: serde_json::Value =
        serde_json::from_str(text.lines().nth(2).ok_or_else(not_a_fork)?).map_err(|_| not_a_fork())?;
    match (v["layer"].as_str(), v["ns"].as_str()) {
        (Some(l), Some(ns)) => {
            let owner = v["owner"][0].as_u64().zip(v["owner"][1].as_u64()).map(|(u, g)| (u as u32, g as u32));
            Ok((LayerId(l.to_owned()), ns.to_owned(), owner))
        }
        _ => Err(not_a_fork()),
    }
}

/// Unmount forks and delete their directories, keeping nothing.
pub fn discard(root: &Path, dirs: &[PathBuf]) -> Result<(), FsError> {
    let jobs = crate::worker_count(dirs.len());
    std::thread::scope(|s| {
        let handles: Vec<_> = (0..jobs)
            .map(|w| {
                s.spawn(move || -> Result<(), FsError> {
                    for dir in dirs.iter().skip(w).step_by(jobs) {
                        let dir = dir.canonicalize()?;
                        record(root, &dir)?;
                        unmount(&dir.join("merged"))?;
                        std::fs::remove_dir_all(&dir)?;
                        let _ = std::fs::remove_file(record_path(root, &dir));
                    }
                    Ok(())
                })
            })
            .collect();
        handles.into_iter().try_for_each(|h| h.join().unwrap())
    })
}

/// Open `path` only if its last component is not a symlink. Reached through `/proc/self/fd`, the components before
/// it are already pinned by an open descriptor.
fn open_nofollow(path: &Path, flags: i32) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | flags).open(path)
}

fn via_fd(f: &std::fs::File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", std::os::fd::AsRawFd::as_raw_fd(f)))
}

fn is_opaque(path: &Path) -> bool {
    let Ok(p) = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()) else { return false };
    let mut value = [0u8; 4];
    // SAFETY: both strings are NUL-terminated and `value` is valid for its length.
    let n = unsafe {
        libc::lgetxattr(p.as_ptr(), c"trusted.overlay.opaque".as_ptr(), value.as_mut_ptr().cast(), value.len())
    };
    n == 1 && value[0] == b'y'
}

/// The fork's changes against its base: upserts and deletes, storing the new chunks.
fn changes(store: &NodusStore, dir: &Path, base: &LayerManifest) -> Result<(Vec<EntryManifest>, Vec<String>), FsError> {
    let (upper, merged) = (dir.join("upper"), dir.join("merged"));
    let mut removed: Vec<String> = Vec::new(); // logical paths whose base contents are gone
    let mut hidden: Vec<String> = Vec::new(); // directories whose base contents are gone
    let mut upserts: HashMap<String, EntryManifest> = HashMap::new();
    let mut deletes: HashSet<String> = HashSet::new();
    let mark = |prefix: &str, p: &str| EntryManifest { path: format!("{prefix}{p}"), chunks: vec![], size: 0 };
    let mut put = |e: EntryManifest| {
        if base.lookup(&e.path).is_none_or(|b| b.chunks != e.chunks || b.size != e.size) {
            upserts.insert(e.path.clone(), e);
        }
    };
    let mut stack = vec![(open_nofollow(&upper, libc::O_DIRECTORY)?, String::new())];
    while let Some((handle, logical)) = stack.pop() {
        for item in std::fs::read_dir(via_fd(&handle))? {
            let item = item?;
            let name = item.file_name().into_string().map_err(|n| bad(format!("name is not UTF-8: {n:?}")))?;
            let p = if logical.is_empty() { name } else { format!("{logical}/{name}") };
            posix::check_path(&p)?;
            let m = std::fs::symlink_metadata(item.path())?;
            let ft = m.file_type();
            if ft.is_char_device() && m.rdev() == 0 {
                removed.push(p);
            } else if ft.is_dir() {
                if is_opaque(&item.path()) {
                    hidden.push(p.clone());
                }
                // A directory left empty is an entry of its own; one with contents is implied by them.
                if std::fs::read_dir(merged.join(&p))?.next().is_none() {
                    put(mark(posix::DIR, &p));
                } else {
                    deletes.insert(format!("{}{p}", posix::DIR));
                }
                deletes.insert(format!("{}{p}", posix::LINK));
                deletes.insert(p.clone());
                stack.push((open_nofollow(&item.path(), libc::O_DIRECTORY)?, p));
            } else if ft.is_file() {
                let mut data = Vec::new();
                let mut file = open_nofollow(&item.path(), 0)?;
                if !file.metadata()?.is_file() {
                    return Err(bad(format!("{p}: changed while being joined")));
                }
                std::io::Read::read_to_end(&mut file, &mut data)?;
                let chunks = store.put_chunks(&posix::tree_chunks(&data))?;
                put(EntryManifest { path: p.clone(), chunks, size: data.len() as u64 });
                if m.mode() & 0o111 != 0 {
                    put(mark(posix::EXEC, &p));
                } else {
                    deletes.insert(format!("{}{p}", posix::EXEC));
                }
                deletes.insert(format!("{}{p}", posix::LINK));
            } else if ft.is_symlink() {
                let target = std::fs::read_link(item.path())?.into_os_string().into_encoded_bytes();
                let chunks = store.put_chunks(&[&target])?;
                put(EntryManifest { path: format!("{}{p}", posix::LINK), chunks, size: target.len() as u64 });
                deletes.insert(p.clone());
                deletes.insert(format!("{}{p}", posix::EXEC));
            } else {
                return Err(bad(format!("{p}: sockets, FIFOs and devices cannot be joined")));
            }
        }
    }
    if !removed.is_empty() || !hidden.is_empty() {
        let removed: HashSet<&str> = removed.iter().map(String::as_str).collect();
        for e in &base.entries {
            let (_, p) = posix::classify(&e.path)?;
            let gone = std::iter::successors(Some(p), |q| q.rsplit_once('/').map(|(a, _)| a))
                .any(|q| removed.contains(q))
                || hidden.iter().any(|h| p != h && posix::under(h, p));
            if gone && !upserts.contains_key(&e.path) {
                deletes.insert(e.path.clone());
            }
        }
    }
    let deletes = deletes.into_iter().filter(|d| base.lookup(d).is_some() && !upserts.contains_key(d)).collect();
    Ok((upserts.into_values().collect(), deletes))
}

/// What an entry becomes: its chunks and size, or `None` for a delete.
type Version = Option<(Vec<crate::Addr>, u64)>;

/// What `join` did with a batch.
#[derive(Default)]
pub struct Joined {
    /// Forks published (or with nothing to publish) and discarded, and their changed entries.
    pub joined: Vec<PathBuf>,
    pub changes: usize,
    /// Forks left mounted and unchanged, with the paths another agent changed first.
    pub conflicts: Vec<(PathBuf, String)>,
}

struct Change {
    dir: PathBuf,
    ns: String,
    layer: LayerId,
    owner: Option<(u32, u32)>,
    upserts: Vec<EntryManifest>,
    deletes: Vec<String>,
}

/// Publish the changes of many forks, one head move per namespace and base, then discard what was published.
pub fn join(store: &NodusStore, root: &Path, dirs: &[PathBuf]) -> Result<Joined, FsError> {
    let jobs = crate::worker_count(dirs.len());
    let read = |dir: &PathBuf| -> Result<Change, FsError> {
        let (layer, ns, owner) = record(root, dir)?;
        // The agent owns its upper directory. Closing the fork to everyone but root stops it swapping a file or
        // directory for a symlink while root reads it.
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        let base = store.manifest_for(&layer)?;
        let (upserts, deletes) = changes(store, dir, &base)?;
        Ok(Change { dir: dir.clone(), ns, layer, owner, upserts, deletes })
    };
    let read = &read;
    let mut all: Vec<(usize, Change)> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..jobs)
            .map(|w| {
                s.spawn(move || {
                    let part = dirs.iter().enumerate().skip(w).step_by(jobs);
                    part.map(|(i, d)| Ok((i, read(d)?))).collect::<Result<Vec<_>, FsError>>()
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect::<Result<Vec<_>, _>>()
    })?
    .into_iter()
    .flatten()
    .collect();
    // Earlier arguments win a clash.
    all.sort_by_key(|(i, _)| *i);

    let mut groups: Vec<((String, String), Vec<Change>)> = Vec::new();
    for (_, c) in all {
        let key = (c.ns.clone(), c.layer.0.clone());
        match groups.iter_mut().find(|(k, _)| *k == key) {
            Some((_, g)) => g.push(c),
            None => groups.push((key, vec![c])),
        }
    }
    let mut out = Joined::default();
    // The namespaces whose head moved, and who their trees belong to.
    let mut moved: Vec<(String, Option<(u32, u32)>)> = Vec::new();
    for ((ns, layer), group) in groups {
        let base = store.manifest_for(&LayerId(layer))?;
        // Forks that agree with each other go out together.
        let mut taken: HashMap<String, Version> = HashMap::new();
        let mut batch: Vec<Change> = Vec::new();
        for c in group {
            let mine: Vec<(String, Version)> = c
                .upserts
                .iter()
                .map(|e| (e.path.clone(), Some((e.chunks.clone(), e.size))))
                .chain(c.deletes.iter().map(|p| (p.clone(), None)))
                .collect();
            let clash: Vec<&str> =
                mine.iter().filter(|(p, v)| taken.get(p).is_some_and(|t| t != v)).map(|(p, _)| p.as_str()).collect();
            if clash.is_empty() {
                taken.extend(mine);
                batch.push(c);
            } else {
                out.conflicts.push((c.dir, clash.join(", ")));
            }
        }
        let owner = batch.first().and_then(|c| c.owner);
        if !taken.is_empty() {
            moved.push((ns.clone(), owner));
        }
        let upserts: Vec<EntryManifest> = taken
            .iter()
            .filter_map(|(p, v)| v.as_ref().map(|(chunks, size)| EntryManifest { path: p.clone(), chunks: chunks.clone(), size: *size }))
            .collect();
        let deletes: Vec<String> = taken.iter().filter(|(_, v)| v.is_none()).map(|(p, _)| p.clone()).collect();
        let together = if taken.is_empty() {
            true
        } else {
            match store.publish_tree_from(&ns, Some(&base), upserts, &deletes, u64::MAX) {
                Ok(_) => true,
                // The head moved, or two forks clash structurally: find out which, one at a time.
                Err(FsError::Conflict(_) | FsError::BadLayer(_)) => false,
                Err(e) => return Err(e),
            }
        };
        for c in batch {
            let n = c.upserts.len() + c.deletes.len();
            if !together && n > 0 {
                match store.publish_tree_from(&ns, Some(&base), c.upserts, &c.deletes, u64::MAX) {
                    Ok(_) => {}
                    Err(FsError::Conflict(paths) | FsError::BadLayer(paths)) => {
                        out.conflicts.push((c.dir, paths));
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            out.changes += n;
            out.joined.push(c.dir);
        }
    }
    // Write the next generation's tree now, while the store is open, so that the next fork only mounts.
    for (ns, owner) in moved {
        if let Some(head) = store.swarm_head(&ns)? {
            tree_for(store, root, &head, owner)?;
        }
    }
    // Nothing is discarded until the publish is on disk.
    if !out.joined.is_empty() {
        sync_fs(root)?;
    }
    discard(root, &out.joined)?;
    Ok(out)
}
