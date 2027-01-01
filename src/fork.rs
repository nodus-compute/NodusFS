// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! Swarm forks (Linux): many agents over one shared tree, at native filesystem speed.
//!
//! `fork` mounts a kernel overlayfs per agent over shared read-only directories, so reads and writes never pass
//! through user space and every agent shares one page cache. `join` costs what changed, not what the tree holds: it
//! compares only the agents' upper directories with the generations made since they forked, and writes the merged
//! changes as one more overlay layer (a delta) that the next `fork` stacks on top. The content-addressed layer is
//! built later, by `publish_pending`, when something needs it. Mounting needs root, or a user namespace
//! (`enter_namespace`), where overlayfs keeps its marks in `user.` attributes instead of `trusted.` ones.
//! Changes under a `.git` directory are never merged: each agent's repository state is its own.
//!
//! State per namespace (`<store>/chains/`): the published head, the written-out tree forks stack on, the deltas
//! numbered by generation, and the squash that stands in for the older ones. Every caller holds the store's lock.

use crate::layer::{EntryManifest, LayerManifest};
use crate::posix::{self, MaterializeOptions};
use crate::store::NodusStore;
use crate::{FsError, LayerId};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::ffi::CString;

/// Overlay layers stacked before a full tree is written again (overlayfs has its own, much higher, limit).
const MAX_STACK: usize = 16;

/// Deltas stacked before `join` merges them into one, by hard link. Bounded by the length of the mount options,
/// which must fit in a page.
const MAX_DELTAS: u64 = 14;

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

/// Whether this process mounts from inside a user namespace, or is an ordinary user who must.
fn unprivileged() -> bool {
    static ANSWER: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ANSWER.get_or_init(|| {
        // SAFETY: no arguments, no memory involved.
        let root = unsafe { libc::geteuid() } == 0;
        let identity = std::fs::read_to_string("/proc/self/uid_map")
            .is_ok_and(|m| m.split_whitespace().eq(["0", "0", "4294967295"]));
        !(root && identity)
    })
}

/// Let an ordinary user mount: move this process, which must still have one thread, into its own user and mount
/// namespaces. It keeps its user and group ids. The mounts are visible to it and its children only. Does nothing as
/// root. Needs Linux 5.11.
pub fn enter_namespace() -> Result<(), FsError> {
    // SAFETY: no arguments, no memory involved.
    let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
    if uid == 0 {
        return Ok(());
    }
    // SAFETY: takes flags only.
    check(unsafe { libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS) }, "create a user namespace")?;
    let map = || -> std::io::Result<()> {
        std::fs::write("/proc/self/setgroups", "deny")?;
        std::fs::write("/proc/self/uid_map", format!("{uid} {uid} 1"))?;
        std::fs::write("/proc/self/gid_map", format!("{gid} {gid} 1"))
    };
    map().map_err(|e| {
        bad(format!("user namespace: {e} (Ubuntu 23.10+: install packaging/apparmor.d/nodusfs, see README)"))
    })
}

/// A store's layers carry one kind of overlay attribute, so it is used either by root or by its ordinary owner.
fn check_mode(root: &Path) -> Result<(), FsError> {
    let (path, mine) = (root.join("overlay-xattr"), if unprivileged() { "user" } else { "trusted" });
    match std::fs::read_to_string(&path) {
        Ok(theirs) if theirs == mine => Ok(()),
        Ok(_) => Err(bad("this store's forks were made by root and by an ordinary user: use one, or another store")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(std::fs::write(path, mine)?),
        Err(e) => Err(e.into()),
    }
}

fn opaque_attr() -> &'static std::ffi::CStr {
    if unprivileged() {
        c"user.overlay.opaque"
    } else {
        c"trusted.overlay.opaque"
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
    if unsafe { libc::umount2(c.as_ptr(), 0) } == 0 {
        return Ok(());
    }
    match std::io::Error::last_os_error().raw_os_error() {
        // Not mounted here: the namespace that mounted it is gone.
        Some(libc::EINVAL | libc::ENOENT) => Ok(()),
        // Something the agent left running still has it open. What it writes from now on is discarded.
        // SAFETY: as above.
        Some(libc::EBUSY) => check(unsafe { libc::umount2(c.as_ptr(), libc::MNT_DETACH) }, "detach"),
        _ => check(-1, &format!("unmount {}", on.display())),
    }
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

/// One view of `layer` in `dir`, outside any namespace: `run` merges it back into a repository itself. Returns the
/// directories under it.
pub(crate) fn mount_snapshot(store: &NodusStore, root: &Path, layer: &LayerId, dir: &Path) -> Result<Vec<PathBuf>, FsError> {
    check_mode(root)?;
    let lower = tree_for(store, root, layer, None)?;
    mount_forks(root, layer, "run", 0, &lower, &[dir.to_path_buf()], None)?;
    Ok(lower)
}

/// Mount one agent view in each of `dirs` over `lower` (topmost first): the agent works in `<dir>/merged`.
fn mount_forks(
    root: &Path,
    layer: &LayerId,
    ns: &str,
    gen: u64,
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
            "lowerdir={},upperdir={},workdir={},metacopy=off,index=off,{}",
            lowerdir.join(":"),
            upper.display(),
            work.display(),
            // The kernel takes no other redirect mode with `userxattr`.
            if unprivileged() { "userxattr,redirect_dir=nofollow" } else { "redirect_dir=off" }
        );
        let record = serde_json::json!({ "layer": layer.0, "ns": ns, "owner": owner, "gen": gen, "lower": lower });
        std::fs::write(dir.join("fork.json"), record.to_string())?;
        // What `join` trusts, and what keeps gc from removing the layer and its trees while the fork exists.
        std::fs::write(record_path(root, &dir), format!("{}\n{}\n{record}\n", layer.0, dir.display()))?;
        mount_overlay(&options, &merged)?;
    }
    Ok(())
}

#[derive(serde::Deserialize)]
struct Record {
    ns: String,
    owner: Option<(u32, u32)>,
    /// The generation the fork was made at.
    gen: u64,
    /// The directories under its upper, topmost first.
    lower: Vec<PathBuf>,
}

/// The store's own record of the fork at `dir`. `<dir>/fork.json` is only a marker: whoever can write the parent of
/// `dir` could forge it.
fn record(root: &Path, dir: &Path) -> Result<Record, FsError> {
    let not_a_fork = || bad(format!("{}: not a fork", dir.display()));
    let text = std::fs::read_to_string(record_path(root, &dir.canonicalize()?)).map_err(|_| not_a_fork())?;
    serde_json::from_str(text.lines().nth(2).ok_or_else(not_a_fork)?).map_err(|_| not_a_fork())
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
                        // Overlayfs leaves this without any permission bits.
                        let _ = std::fs::set_permissions(dir.join("work/work"), std::fs::Permissions::from_mode(0o700));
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

pub(crate) fn is_opaque(path: &Path) -> bool {
    let Ok(p) = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()) else { return false };
    let mut value = [0u8; 4];
    // SAFETY: both strings are NUL-terminated and `value` is valid for its length.
    let n = unsafe {
        libc::lgetxattr(p.as_ptr(), opaque_attr().as_ptr(), value.as_mut_ptr().cast(), value.len())
    };
    n == 1 && value[0] == b'y'
}

/// What `upper` changes in `base`: upserts and deletes, storing the new chunks.
fn changes(store: &NodusStore, upper: &Path, base: &LayerManifest) -> Result<(Vec<EntryManifest>, Vec<String>), FsError> {
    let mut dirs: Vec<String> = Vec::new();
    let mut removed: Vec<String> = Vec::new(); // logical paths whose base contents are gone
    let mut hidden: Vec<String> = Vec::new(); // directories whose base contents are gone
    let mut upserts: HashMap<String, EntryManifest> = HashMap::new();
    let mut deletes: HashSet<String> = HashSet::new();
    let mark = |prefix: &str, p: &str| EntryManifest { path: format!("{prefix}{p}"), chunks: vec![], size: 0 };
    let put = |upserts: &mut HashMap<String, EntryManifest>, e: EntryManifest| {
        if base.lookup(&e.path).is_none_or(|b| b.chunks != e.chunks || b.size != e.size) {
            upserts.insert(e.path.clone(), e);
        }
    };
    let mut stack = vec![(open_nofollow(upper, libc::O_DIRECTORY)?, String::new())];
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
                dirs.push(p.clone());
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
                put(&mut upserts, EntryManifest { path: p.clone(), chunks, size: data.len() as u64 });
                if m.mode() & 0o111 != 0 {
                    put(&mut upserts, mark(posix::EXEC, &p));
                } else {
                    deletes.insert(format!("{}{p}", posix::EXEC));
                }
                deletes.insert(format!("{}{p}", posix::LINK));
            } else if ft.is_symlink() {
                let target = std::fs::read_link(item.path())?.into_os_string().into_encoded_bytes();
                let chunks = store.put_chunks(&[&target])?;
                put(&mut upserts, EntryManifest { path: format!("{}{p}", posix::LINK), chunks, size: target.len() as u64 });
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
    // A directory left empty is an entry of its own; one with contents is implied by them. Deepest first, so that
    // an empty child counts as its parent's content.
    dirs.sort_by_key(|d| std::cmp::Reverse(d.len()));
    let mut filled: HashSet<String> = HashSet::new();
    for e in upserts.values() {
        let (kind, p) = posix::classify(&e.path)?;
        if kind != posix::Kind::Exec {
            filled.extend(std::iter::successors(p.rsplit_once('/'), |(q, _)| q.rsplit_once('/')).map(|(a, _)| a.to_owned()));
        }
    }
    for d in dirs {
        let kept = filled.contains(&d)
            || ["", posix::LINK, posix::DIR].iter().any(|kind| {
                let prefix = format!("{kind}{d}/");
                let start = base.entries.partition_point(|e| e.path.as_str() < prefix.as_str());
                base.entries[start..].iter().take_while(|e| e.path.starts_with(&prefix)).any(|e| !deletes.contains(&e.path))
            });
        let path = format!("{}{d}", posix::DIR);
        if kept {
            deletes.insert(path);
        } else {
            deletes.remove(&path);
            if base.lookup(&path).is_none() {
                upserts.insert(path.clone(), EntryManifest { path, chunks: vec![], size: 0 });
            }
            filled.extend(std::iter::successors(d.rsplit_once('/'), |(q, _)| q.rsplit_once('/')).map(|(a, _)| a.to_owned()));
        }
    }
    let deletes = deletes.into_iter().filter(|d| base.lookup(d).is_some() && !upserts.contains_key(d)).collect();
    Ok((upserts.into_values().collect(), deletes))
}

/// What an upper directory does to one path.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Op {
    File { exec: bool },
    Link,
    Removed,
    /// `opaque`: nothing below shows through. Otherwise the directory only holds other changes.
    Dir { opaque: bool },
}

impl Op {
    fn replaces(self) -> bool {
        self != Op::Dir { opaque: false }
    }
}

/// The changes in one upper (or delta) directory, by logical path. Parents sort before their contents.
struct Set {
    root: PathBuf,
    ops: BTreeMap<String, Op>,
    /// Files whose contents are a line merge rather than what is under `root`.
    merged: HashMap<String, Vec<u8>>,
}

impl Set {
    fn contents(&self, p: &str, op: Op) -> Result<Vec<u8>, FsError> {
        match self.merged.get(p) {
            Some(data) => Ok(data.clone()),
            None => contents(&self.root, p, op),
        }
    }
}

/// The directory holding `rel`, pinned by descriptor, and the last component.
fn parent_under<'a>(root: &Path, rel: &'a str) -> std::io::Result<(std::fs::File, &'a str)> {
    let mut dir = open_nofollow(root, libc::O_DIRECTORY)?;
    let mut parts: Vec<&str> = rel.split('/').collect();
    let name = parts.pop().unwrap_or(rel);
    for part in parts {
        dir = open_nofollow(&via_fd(&dir).join(part), libc::O_DIRECTORY)?;
    }
    Ok((dir, name))
}

/// The contents of the regular file or symlink `rel` below `root`, following no symlink on the way.
fn contents(root: &Path, rel: &str, op: Op) -> Result<Vec<u8>, FsError> {
    let (dir, name) = parent_under(root, rel)?;
    let path = via_fd(&dir).join(name);
    if op == Op::Link {
        return Ok(std::fs::read_link(path)?.into_os_string().into_encoded_bytes());
    }
    let mut file = open_nofollow(&path, 0)?;
    if !file.metadata()?.is_file() {
        return Err(bad(format!("{rel}: changed while being joined")));
    }
    let mut data = Vec::new();
    std::io::Read::read_to_end(&mut file, &mut data)?;
    Ok(data)
}

/// What `rel` is in a stack of read-only directories, topmost first, and the directory that has it.
pub(crate) fn below<'a>(lower: &'a [PathBuf], rel: &str) -> Option<(&'a Path, std::fs::Metadata)> {
    for layer in lower {
        let (mut path, mut opaque) = (layer.clone(), false);
        let mut parts = rel.split('/').peekable();
        while let Some(part) = parts.next() {
            path.push(part);
            let Ok(m) = std::fs::symlink_metadata(&path) else { break };
            if m.file_type().is_char_device() && m.rdev() == 0 {
                return None;
            }
            if parts.peek().is_none() {
                return Some((layer, m));
            }
            if !m.is_dir() {
                return None;
            }
            opaque |= is_opaque(&path);
        }
        if opaque {
            return None;
        }
    }
    None
}

/// Walk an upper directory. Entries that leave `lower` as it was (a file copied up but not changed) are left out,
/// unless `lower` is empty.
fn scan(upper: &Path, lower: &[PathBuf]) -> Result<Set, FsError> {
    let mut ops = BTreeMap::new();
    // With each directory: whether it hides what is below, so that nothing inside it counts as unchanged.
    let mut stack = vec![(open_nofollow(upper, libc::O_DIRECTORY)?, String::new(), false)];
    while let Some((handle, logical, hidden)) = stack.pop() {
        for item in std::fs::read_dir(via_fd(&handle))? {
            let item = item?;
            let name = item.file_name().into_string().map_err(|n| bad(format!("name is not UTF-8: {n:?}")))?;
            let p = if logical.is_empty() { name } else { format!("{logical}/{name}") };
            posix::check_path(&p)?;
            let m = std::fs::symlink_metadata(item.path())?;
            let ft = m.file_type();
            let op = if ft.is_char_device() && m.rdev() == 0 {
                Op::Removed
            } else if ft.is_dir() {
                let opaque = is_opaque(&item.path());
                stack.push((open_nofollow(&item.path(), libc::O_DIRECTORY)?, p.clone(), hidden || opaque));
                Op::Dir { opaque }
            } else if ft.is_file() {
                Op::File { exec: m.mode() & 0o111 != 0 }
            } else if ft.is_symlink() {
                Op::Link
            } else {
                return Err(bad(format!("{p}: sockets, FIFOs and devices cannot be joined")));
            };
            let unchanged = !hidden
                && !lower.is_empty()
                && match (op, below(lower, &p)) {
                    (Op::Removed, None) => true,
                    (Op::Dir { opaque: false }, Some((_, old))) => old.is_dir(),
                    (Op::File { exec }, Some((at, old))) => {
                        old.is_file()
                            && old.len() == m.len()
                            && (old.mode() & 0o111 != 0) == exec
                            && contents(at, &p, op)? == contents(upper, &p, op)?
                    }
                    (Op::Link, Some((at, old))) => {
                        old.file_type().is_symlink() && contents(at, &p, op)? == contents(upper, &p, op)?
                    }
                    _ => false,
                };
            if !unchanged {
                ops.insert(p, op);
            }
        }
    }
    Ok(Set { root: upper.to_path_buf(), ops, merged: HashMap::new() })
}

/// Whether both sides leave the same thing at `p`. A replaced directory is the same only if everything in it is.
fn same(a: &Set, b: &Set, p: &str) -> Result<bool, FsError> {
    let (Some(&x), Some(&y)) = (a.ops.get(p), b.ops.get(p)) else { return Ok(false) };
    if x != y {
        return Ok(false);
    }
    Ok(match x {
        Op::File { .. } | Op::Link => a.contents(p, x)? == b.contents(p, y)?,
        Op::Removed | Op::Dir { opaque: false } => true,
        Op::Dir { opaque: true } => {
            let prefix = format!("{p}/");
            let inside = |s: &Set| -> Vec<String> {
                s.ops.range(prefix.clone()..).take_while(|(q, _)| q.starts_with(&prefix)).map(|(q, _)| q.clone()).collect()
            };
            let names = inside(a);
            let mut equal = names == inside(b);
            for q in &names {
                equal = equal && same(a, b, q)?;
            }
            equal
        }
    })
}

/// Paths where `mine` and `theirs` cannot both hold: different results for one path, or one side changing something
/// below a path the other replaced.
fn clashes(mine: &Set, theirs: &Set) -> Result<Vec<String>, FsError> {
    let mut out = Vec::new();
    for (p, op) in &mine.ops {
        if let Some(other) = theirs.ops.get(p) {
            if (op.replaces() || other.replaces()) && !same(mine, theirs, p)? {
                out.push(p.clone());
                continue;
            }
        }
        for (i, _) in p.match_indices('/') {
            let above = &p[..i];
            if theirs.ops.get(above).is_some_and(|o| o.replaces()) && !same(mine, theirs, above)? {
                out.push(p.clone());
                break;
            }
        }
        if op.replaces() && !same(mine, theirs, p)? {
            let prefix = format!("{p}/");
            if theirs.ops.range(prefix.clone()..).next().is_some_and(|(q, _)| q.starts_with(&prefix)) {
                out.push(p.clone());
            }
        }
    }
    out.dedup();
    Ok(out)
}

/// Merge `mine`'s changes to the file at `p` with the changes `others` (oldest first) made to it since the fork's
/// view `lower`. `false` when that is not a clean merge of text: the clash then stands.
fn merge_lines(mine: &mut Set, others: &[&Set], lower: &[PathBuf], p: &str) -> Result<bool, FsError> {
    let Some(&Op::File { exec }) = mine.ops.get(p) else { return Ok(false) };
    // What the others left at `p`: the last to write it, unless someone removed or replaced it afterwards.
    let mut current: Option<(&Set, Op)> = None;
    for &set in others {
        if let Some(&op) = set.ops.get(p) {
            current = Some((set, op));
        } else if p.match_indices('/').any(|(i, _)| set.ops.get(&p[..i]).is_some_and(|o| o.replaces())) {
            current = None;
        }
    }
    let Some((theirs, op @ Op::File { exec: their_exec })) = current else { return Ok(false) };
    let Some((at, old)) = below(lower, p).filter(|(_, m)| m.is_file()) else { return Ok(false) };
    let was_exec = old.mode() & 0o111 != 0;
    let base = contents(at, p, Op::File { exec: was_exec })?;
    let (ours, new) = (theirs.contents(p, op)?, mine.contents(p, Op::File { exec })?);
    // As git does: anything with a NUL byte is binary and has no lines to merge.
    if [&base, &ours, &new].iter().any(|data| data.contains(&0)) {
        return Ok(false);
    }
    let Ok(data) = diffy::merge_bytes(&base, &ours, &new) else { return Ok(false) };
    mine.merged.insert(p.to_owned(), data);
    // Whichever side changed the executable bit wins.
    mine.ops.insert(p.to_owned(), Op::File { exec: if exec == was_exec { their_exec } else { exec } });
    Ok(true)
}

fn remove_any(path: &Path) -> Result<(), FsError> {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => Ok(std::fs::remove_dir_all(path)?),
        Ok(_) => Ok(std::fs::remove_file(path)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

fn set_opaque(path: &Path) -> Result<(), FsError> {
    let p = cstr(path)?;
    // SAFETY: both strings are NUL-terminated and the value is one valid byte.
    let r = unsafe { libc::lsetxattr(p.as_ptr(), opaque_attr().as_ptr(), b"y".as_ptr().cast(), 1, 0) };
    check(r, &format!("opaque {}", path.display()))
}

/// Lay `set` over the overlay layer at `to`, which only root has written. `newer` says `set` came after what is there
/// (composing generations), not beside it (forks of one batch). Files are copied, never moved or linked, so nothing an
/// agent still holds open reaches the shared layer; only our own layers (`newer`), never written again, are hard
/// linked instead.
fn apply(set: &Set, to: &Path, owner: Option<(u32, u32)>, newer: bool) -> Result<(), FsError> {
    let own = |path: &Path| -> Result<(), FsError> {
        if let Some((u, g)) = owner {
            std::os::unix::fs::lchown(path, Some(u), Some(g))?;
        }
        Ok(())
    };
    for (p, &op) in &set.ops {
        // Parents sort first, so each is already a directory by the time its contents arrive.
        let mut dir = to.to_path_buf();
        for part in p.split('/').rev().skip(1).collect::<Vec<_>>().into_iter().rev() {
            dir.push(part);
            if !std::fs::symlink_metadata(&dir).is_ok_and(|m| m.is_dir()) {
                let replaced = std::fs::symlink_metadata(&dir).is_ok();
                remove_any(&dir)?;
                std::fs::create_dir(&dir)?;
                set_owner(&dir, owner)?;
                if replaced {
                    set_opaque(&dir)?;
                }
            }
        }
        let dest = to.join(p);
        match op {
            Op::Dir { opaque } => {
                let there = std::fs::symlink_metadata(&dest).ok();
                let keep = there.as_ref().is_some_and(|m| m.is_dir())
                    && (!opaque || (!newer && is_opaque(&dest)));
                if !keep {
                    let replaced = there.is_some();
                    remove_any(&dest)?;
                    std::fs::create_dir(&dest)?;
                    set_owner(&dest, owner)?;
                    if opaque || replaced {
                        set_opaque(&dest)?;
                    }
                }
            }
            Op::Removed => {
                remove_any(&dest)?;
                let c = cstr(&dest)?;
                // SAFETY: `c` is a NUL-terminated string.
                check(unsafe { libc::mknod(c.as_ptr(), libc::S_IFCHR, 0) }, &format!("whiteout {p}"))?;
            }
            Op::Link => {
                let target = set.contents(p, op)?;
                remove_any(&dest)?;
                let target = <std::ffi::OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(&target);
                std::os::unix::fs::symlink(target, &dest)?;
                own(&dest)?;
            }
            Op::File { .. } if newer => {
                remove_any(&dest)?;
                std::fs::hard_link(set.root.join(p), &dest)?;
            }
            Op::File { exec } => {
                let data = set.contents(p, op)?;
                remove_any(&dest)?;
                std::fs::write(&dest, data)?;
                std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(if exec { 0o755 } else { 0o644 }))?;
                own(&dest)?;
            }
        }
    }
    Ok(())
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Chain {
    ns: String,
    /// The namespace head as of generation `published`.
    head: LayerId,
    published: u64,
    /// Generations so far; delta `n` leads from generation `n` to `n + 1`.
    count: u64,
    /// New forks mount the tree of `base`, then the squash of generations `..squashed`, then the later deltas.
    base: LayerId,
    squashed: u64,
}

fn key(ns: &str) -> String {
    ns.chars().map(|c| if c.is_alphanumeric() || c == '-' || c == '_' { c } else { '_' }).collect()
}

impl Chain {
    fn path(root: &Path, ns: &str) -> PathBuf {
        root.join("chains").join(format!("{}.json", key(ns)))
    }

    fn load(root: &Path, ns: &str) -> Result<Option<Chain>, FsError> {
        match std::fs::read(Self::path(root, ns)) {
            Ok(raw) => serde_json::from_slice(&raw).map(Some).map_err(|e| FsError::Corrupt(format!("chain {ns}: {e}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn save(&self, root: &Path) -> Result<(), FsError> {
        let path = Self::path(root, &self.ns);
        std::fs::create_dir_all(root.join("chains"))?;
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec(self).map_err(|e| FsError::Corrupt(e.to_string()))?)?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    fn delta(&self, root: &Path, n: u64) -> PathBuf {
        root.join("deltas").join(key(&self.ns)).join(n.to_string())
    }

    fn squash(&self, root: &Path) -> PathBuf {
        self.delta(root, self.squashed).with_extension("squash")
    }

    /// An empty directory for a layer to be written into.
    fn blank(&self, root: &Path, path: &Path, owner: Option<(u32, u32)>) -> Result<(), FsError> {
        let all = root.join("deltas");
        std::fs::create_dir_all(all.join(key(&self.ns)))?;
        // Only root (the mounter) reaches the shared files directly.
        std::fs::set_permissions(&all, std::fs::Permissions::from_mode(0o700))?;
        remove_any(path)?;
        std::fs::create_dir(path)?;
        set_owner(path, owner)
    }

    /// Lay generations `from..count`, over `squash` if given, as one layer at `to`.
    fn compose(
        &self,
        root: &Path,
        to: &Path,
        owner: Option<(u32, u32)>,
        squash: Option<PathBuf>,
        from: u64,
    ) -> Result<(), FsError> {
        self.blank(root, to, owner)?;
        for dir in squash.into_iter().chain((from..self.count).map(|n| self.delta(root, n))) {
            apply(&scan(&dir, &[])?, to, owner, true)?;
        }
        Ok(())
    }
}

/// Remove the whiteouts in `layer` that hide nothing in `lower`. Overlayfs only filters whiteouts in directories
/// that more than one layer contributes to, so a needless one would show up as a file.
fn drop_needless_whiteouts(layer: &Path, lower: &[PathBuf]) -> Result<(), FsError> {
    let set = scan(layer, &[])?;
    for (p, _) in set.ops.iter().filter(|(_, &op)| op == Op::Removed) {
        let cut_off = p.match_indices('/').any(|(i, _)| is_opaque(&layer.join(&p[..i])));
        if cut_off || below(lower, p).is_none() {
            std::fs::remove_file(layer.join(p))?;
        }
    }
    Ok(())
}

fn head_on_disk(root: &Path, ns: &str) -> Option<LayerId> {
    let text = std::fs::read_to_string(root.join("swarms").join(key(ns)).join("head")).ok()?;
    Some(LayerId(text.trim().to_owned()))
}

type Open<'a> = &'a dyn Fn() -> Result<Arc<NodusStore>, FsError>;

/// Someone else (a network push, a mount) moved the head: record what they changed as one more generation.
fn follow(chain: &mut Chain, root: &Path, open: Open, owner: Option<(u32, u32)>) -> Result<(), FsError> {
    let Some(head) = head_on_disk(root, &chain.ns) else { return Ok(()) };
    // With unpublished generations, `publish` reports the conflict instead.
    if head == chain.head || chain.published != chain.count {
        return Ok(());
    }
    let store = open()?;
    let (new, old) = (store.manifest_for(&head)?, store.manifest_for(&chain.head)?);
    let delta = chain.delta(root, chain.count);
    chain.blank(root, &delta, owner)?;
    let opts = MaterializeOptions { owner, ..MaterializeOptions::default() };
    write_delta(&store, &new, &old, &delta, &opts)?;
    sync_fs(root)?;
    chain.count += 1;
    chain.published = chain.count;
    chain.head = head;
    chain.save(root)
}

/// Mount a view of the namespace's newest generation in each of `dirs`. The store is opened only for the first fork,
/// and after someone else published. `layer` seeds an empty namespace.
pub fn fork(
    root: &Path,
    open: Open,
    ns: &str,
    layer: Option<LayerId>,
    owner: Option<(u32, u32)>,
    dirs: &[PathBuf],
) -> Result<(), FsError> {
    // Mount options and fork records need paths that mean the same from any working directory.
    let root = &root.canonicalize()?;
    check_mode(root)?;
    let head = match head_on_disk(root, ns) {
        Some(head) => head,
        None => {
            let layer = layer.clone().ok_or_else(|| bad(format!("namespace {ns} is empty: pass --layer")))?;
            let store = open()?;
            let manifest = store.manifest_for(&layer)?;
            store.swarm_commit(ns, (*manifest).clone(), None)?;
            layer
        }
    };
    let mut chain = match Chain::load(root, ns)? {
        Some(chain) => chain,
        None => Chain { ns: ns.to_owned(), head: head.clone(), published: 0, count: 0, base: head.clone(), squashed: 0 },
    };
    if layer.is_some_and(|l| l != head && l != chain.base) {
        return Err(bad(format!("namespace {ns} already has a head: --layer only seeds an empty one")));
    }
    follow(&mut chain, root, open, owner)?;
    chain.save(root)?;
    let trees = match lowers(root, &chain.base, owner) {
        Some(trees) => trees,
        None => tree_for(&*open()?, root, &chain.base, owner)?,
    };
    let mut lower: Vec<PathBuf> = (chain.squashed..chain.count).rev().map(|n| chain.delta(root, n)).collect();
    if chain.squashed > 0 {
        lower.push(chain.squash(root));
    }
    lower.extend(trees);
    mount_forks(root, &chain.base, ns, chain.count, &lower, dirs, owner)
}

/// What `join` did with a batch.
#[derive(Default)]
pub struct Joined {
    /// Forks merged (or with nothing to merge) and discarded, and their changed paths.
    pub joined: Vec<PathBuf>,
    pub changes: usize,
    /// Files that two agents changed on different lines, merged.
    pub merged: usize,
    /// Forks left mounted and unchanged, with the paths another agent changed first.
    pub conflicts: Vec<(PathBuf, String)>,
}

/// Merge the changes of many forks into one new generation per namespace, then discard what was merged. Costs what
/// the forks and the generations since them changed; every `MAX_DELTAS` generations it also links the accumulated
/// changes into one layer.
pub fn join(root: &Path, open: Open, dirs: &[PathBuf]) -> Result<Joined, FsError> {
    let root = &root.canonicalize()?;
    check_mode(root)?;
    let jobs = crate::worker_count(dirs.len());
    let read = |dir: &PathBuf| -> Result<(PathBuf, Record, Set), FsError> {
        let record = record(root, dir)?;
        // The agent owns its upper directory. Closing the fork to everyone but root keeps it from changing what is
        // being merged.
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        let mut set = scan(&dir.join("upper"), &record.lower)?;
        set.ops.retain(|p, _| !p.split('/').any(|part| part == ".git"));
        Ok((dir.clone(), record, set))
    };
    let read = &read;
    let mut all: Vec<(usize, (PathBuf, Record, Set))> = std::thread::scope(|s| {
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

    let mut groups: BTreeMap<String, Vec<(PathBuf, Record, Set)>> = BTreeMap::new();
    for (_, fork) in all {
        groups.entry(fork.1.ns.clone()).or_default().push(fork);
    }
    let mut out = Joined::default();
    let mut grown: Vec<(Chain, Option<(u32, u32)>)> = Vec::new();
    for (ns, group) in groups {
        let mut chain = Chain::load(root, &ns)?.ok_or_else(|| bad(format!("namespace {ns} has no forks")))?;
        let owner = group.first().and_then(|(_, r, _)| r.owner);
        follow(&mut chain, root, open, owner)?;
        let oldest = group.iter().map(|(_, r, _)| r.gen).min().unwrap_or(chain.count);
        let since: Vec<Set> = (oldest..chain.count).map(|n| scan(&chain.delta(root, n), &[])).collect::<Result<_, _>>()?;
        let mut batch: Vec<(PathBuf, Set)> = Vec::new();
        for (dir, record, mut set) in group {
            let others: Vec<&Set> =
                since.iter().skip((record.gen - oldest) as usize).chain(batch.iter().map(|(_, s)| s)).collect();
            let mut clash: Vec<String> = Vec::new();
            for other in &others {
                clash.extend(clashes(&set, other)?);
            }
            clash.sort();
            clash.dedup();
            let mut left: Vec<String> = Vec::new();
            for p in clash {
                if !merge_lines(&mut set, &others, &record.lower, &p)? {
                    left.push(p);
                }
            }
            if left.is_empty() {
                out.merged += set.merged.len();
                batch.push((dir, set));
            } else {
                out.conflicts.push((dir, left.join(", ")));
            }
        }
        if batch.iter().any(|(_, set)| !set.ops.is_empty()) {
            let delta = chain.delta(root, chain.count);
            chain.blank(root, &delta, owner)?;
            for (_, set) in &batch {
                apply(set, &delta, owner, false)?;
            }
            // The layer must be on disk before the chain names it.
            sync_fs(&delta)?;
            chain.count += 1;
            chain.save(root)?;
            grown.push((chain, owner));
        }
        for (dir, set) in batch {
            out.changes += set.ops.values().filter(|o| o.replaces()).count();
            out.joined.push(dir);
        }
    }
    if !out.joined.is_empty() {
        sync_fs(root)?;
    }
    discard(root, &out.joined)?;
    for (mut chain, owner) in grown {
        if chain.count - chain.squashed >= MAX_DELTAS {
            compact(&mut chain, root, owner)?;
        }
    }
    Ok(out)
}

/// Build the content-addressed layer for every unpublished generation and move the head to it.
fn publish(chain: &mut Chain, root: &Path, store: &NodusStore) -> Result<(), FsError> {
    if chain.published == chain.count {
        return Ok(());
    }
    let composed = chain.delta(root, chain.count).with_extension("publish");
    chain.compose(root, &composed, None, None, chain.published)?;
    let head = store.manifest_for(&chain.head)?;
    let (upserts, deletes) = changes(store, &composed, &head)?;
    if !upserts.is_empty() || !deletes.is_empty() {
        chain.head = store.publish_tree_from(&chain.ns, Some(&head), upserts, &deletes, u64::MAX)?;
    }
    remove_any(&composed)?;
    chain.published = chain.count;
    chain.save(root)
}

/// Publish every namespace's pending generations. Anything that reads heads from the store calls this first.
pub fn publish_pending(root: &Path, store: &NodusStore) -> Result<Vec<(String, LayerId)>, FsError> {
    let Ok(entries) = std::fs::read_dir(root.join("chains")) else { return Ok(Vec::new()) };
    let root = root.canonicalize()?;
    let mut out = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "json") {
            let mut chain: Chain = serde_json::from_slice(&std::fs::read(&path)?)
                .map_err(|e| FsError::Corrupt(format!("{}: {e}", path.display())))?;
            publish(&mut chain, &root, store)?;
            out.push((chain.ns, chain.head));
        }
    }
    Ok(out)
}

/// Stand one linked squash in for the stacked deltas, and drop the layers no fork needs any more.
fn compact(chain: &mut Chain, root: &Path, owner: Option<(u32, u32)>) -> Result<(), FsError> {
    let next = chain.delta(root, chain.count).with_extension("squash");
    let previous = (chain.squashed > 0).then(|| chain.squash(root));
    chain.compose(root, &next, owner, previous, chain.squashed)?;
    let trees = lowers(root, &chain.base, owner).ok_or_else(|| bad(format!("tree of {} is missing", chain.base)))?;
    drop_needless_whiteouts(&next, &trees)?;
    sync_fs(&next)?;
    chain.squashed = chain.count;
    chain.save(root)?;
    // Kept: deltas still to be published, what a live fork mounts, and the deltas from its generation on, which `join`
    // checks it against.
    let mut mounted: HashSet<PathBuf> = HashSet::new();
    let mut oldest = chain.squashed.min(chain.published);
    for entry in std::fs::read_dir(root.join("forks"))? {
        let text = std::fs::read_to_string(entry?.path())?;
        let Some(record) = text.lines().nth(2).and_then(|l| serde_json::from_str::<Record>(l).ok()) else { continue };
        if key(&record.ns) == key(&chain.ns) {
            oldest = oldest.min(record.gen);
            mounted.extend(record.lower);
        }
    }
    for entry in std::fs::read_dir(root.join("deltas").join(key(&chain.ns)))? {
        let path = entry?.path();
        let number = path.file_stem().and_then(|n| n.to_str()).and_then(|n| n.parse::<u64>().ok());
        let stale = match path.extension() {
            None => number.is_some_and(|n| n < oldest),
            Some(_) => number.is_some_and(|n| n < chain.squashed),
        };
        if stale && !mounted.contains(&path) {
            remove_any(&path)?;
        }
    }
    Ok(())
}
