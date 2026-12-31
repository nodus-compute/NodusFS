// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! Swarm forks (Linux): many agents over one shared tree, at native filesystem speed.
//!
//! `fork` writes a layer out once (`<store>/trees/`) and mounts a kernel overlayfs per agent over it, so reads and
//! writes never pass through user space and every agent shares one page cache. `join` reads only the agent's upper
//! directory (the cost follows what changed, not the size of the tree) and publishes it onto the namespace head,
//! refusing if another agent changed the same path first. Mounting needs root.

use crate::layer::{EntryManifest, LayerManifest};
use crate::posix::{self, MaterializeOptions};
use crate::store::NodusStore;
use crate::{FsError, LayerId};
use std::collections::{HashMap, HashSet};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

fn bad(msg: impl Into<String>) -> FsError {
    FsError::BadLayer(msg.into())
}

fn run(cmd: &mut Command) -> Result<(), FsError> {
    let out = cmd.output()?;
    if out.status.success() {
        Ok(())
    } else {
        Err(bad(format!("{cmd:?}: {}", String::from_utf8_lossy(&out.stderr).trim())))
    }
}

/// The shared read-only copy of `layer`, written out on first use. Files that match an earlier tree are hard-linked
/// from it, so the tree after a join costs what changed. Agents never write here: overlayfs copies a file up first.
pub fn tree_for(store: &NodusStore, root: &Path, layer: &LayerId, owner: Option<(u32, u32)>) -> Result<PathBuf, FsError> {
    let trees = root.join("trees");
    std::fs::create_dir_all(&trees)?;
    // Only root (the mounter) reaches the shared files directly.
    std::fs::set_permissions(&trees, std::fs::Permissions::from_mode(0o700))?;
    let suffix = owner.map_or_else(|| "-self".to_owned(), |(u, g)| format!("-{u}-{g}"));
    let dest = trees.join(format!("{}{suffix}", layer.0));
    if dest.is_dir() {
        return Ok(dest);
    }
    let tmp = trees.join(format!(".tmp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir(&tmp)?;
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o755))?;
    if let Some((u, g)) = owner {
        std::os::unix::fs::lchown(&tmp, Some(u), Some(g))?;
    }
    let manifest = store.manifest_for(layer)?;
    let earlier = std::fs::read_dir(&trees)?
        .filter_map(Result::ok)
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let id = name.strip_suffix(&suffix)?.to_owned();
            Some((e.metadata().ok()?.modified().ok()?, id, e.path()))
        })
        .max_by_key(|(t, ..)| *t);
    if let Some((_, id, path)) = earlier {
        if let Ok(prev) = store.manifest_for(&LayerId(id)) {
            link_unchanged(&manifest, &prev, &path, &tmp, owner)?;
        }
    }
    // Writes what the links did not provide.
    let opts = MaterializeOptions { owner, skip_existing: true, ..MaterializeOptions::default() };
    posix::materialize(&manifest.entries, &tmp, &opts, || Ok(posix::StoreFetch(store)))?;
    std::fs::rename(&tmp, &dest)?;
    Ok(dest)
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

/// Fork `layer` into each of `dirs`: the agent works in `<dir>/merged`.
pub fn fork(
    store: &NodusStore,
    root: &Path,
    layer: &LayerId,
    ns: &str,
    dirs: &[PathBuf],
    owner: Option<(u32, u32)>,
) -> Result<(), FsError> {
    let lower = tree_for(store, root, layer, owner)?;
    let lower = lower.canonicalize()?;
    std::fs::create_dir_all(root.join("forks"))?;
    for dir in dirs {
        std::fs::create_dir_all(dir)?;
        let dir = dir.canonicalize()?;
        let (upper, work, merged) = (dir.join("upper"), dir.join("work"), dir.join("merged"));
        for d in [&upper, &work, &merged] {
            std::fs::create_dir(d)?;
        }
        // The merged root takes its owner and mode from the upper directory.
        std::fs::set_permissions(&upper, std::fs::Permissions::from_mode(0o755))?;
        if let Some((u, g)) = owner {
            std::os::unix::fs::lchown(&upper, Some(u), Some(g))?;
        }
        let paths = [&lower, &upper, &work];
        if paths.iter().any(|p| p.to_string_lossy().contains([',', ':'])) {
            return Err(bad("overlayfs paths cannot contain ',' or ':'"));
        }
        // `redirect_dir`, `metacopy` and `index` off keep the upper directory self-contained.
        let options = format!(
            "lowerdir={},upperdir={},workdir={},redirect_dir=off,metacopy=off,index=off",
            lower.display(),
            upper.display(),
            work.display()
        );
        let record = serde_json::json!({ "layer": layer.0, "ns": ns });
        std::fs::write(dir.join("fork.json"), record.to_string())?;
        // Keeps gc from removing the layer and its tree while the fork exists.
        std::fs::write(record_path(root, &dir), format!("{}\n{}\n", layer.0, dir.display()))?;
        run(Command::new("mount").args(["-t", "overlay", "overlay", "-o", &options]).arg(&merged))?;
    }
    Ok(())
}

fn record(dir: &Path) -> Result<(LayerId, String), FsError> {
    let v: serde_json::Value = serde_json::from_slice(&std::fs::read(dir.join("fork.json"))?)
        .map_err(|e| bad(format!("fork.json: {e}")))?;
    match (v["layer"].as_str(), v["ns"].as_str()) {
        (Some(l), Some(ns)) => Ok((LayerId(l.to_owned()), ns.to_owned())),
        _ => Err(bad(format!("{}: not a fork", dir.display()))),
    }
}

/// Unmount a fork and delete its directory, keeping nothing.
pub fn discard(root: &Path, dir: &Path) -> Result<(), FsError> {
    let dir = dir.canonicalize()?;
    record(&dir)?;
    run(Command::new("umount").arg(dir.join("merged")))?;
    std::fs::remove_dir_all(&dir)?;
    let _ = std::fs::remove_file(record_path(root, &dir));
    Ok(())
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
    let mut stack = vec![(upper.clone(), String::new())];
    while let Some((path, logical)) = stack.pop() {
        for item in std::fs::read_dir(&path)? {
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
                stack.push((item.path(), p));
            } else if ft.is_file() {
                let data = std::fs::read(item.path())?;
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

/// What `join` did with one fork.
pub enum Joined {
    /// Published (or nothing to publish); the fork is gone.
    Ok { changed: usize },
    /// Another agent changed these paths first. The fork is left mounted and unchanged.
    Conflict(String),
}

/// Publish one fork's changes onto its namespace head, then discard it.
pub fn join(store: &NodusStore, root: &Path, dir: &Path) -> Result<Joined, FsError> {
    let (layer, ns) = record(dir)?;
    let base = store.manifest_for(&layer)?;
    let (upserts, deletes) = changes(store, dir, &base)?;
    let changed = upserts.len() + deletes.len();
    if changed > 0 {
        match store.publish_tree_from(&ns, Some(&base), upserts, &deletes, u64::MAX) {
            Ok(_) => {}
            Err(FsError::Conflict(paths)) => return Ok(Joined::Conflict(paths)),
            Err(e) => return Err(e),
        }
    }
    discard(root, dir)?;
    Ok(Joined::Ok { changed })
}
