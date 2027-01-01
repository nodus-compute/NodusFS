// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! Bring what an agent changed in its view back into a live repository.
//!
//! The repository is the destination and may have moved on since the view was made: the user edited it, or another
//! agent's changes arrived. So every path is a three-way comparison of the view's starting tree (`base`), the view
//! (`new`) and the repository (`now`). All or nothing: one path that cannot be merged and nothing is written.

use crate::FsError;
use std::collections::BTreeSet;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

/// The tree an agent's view started from.
pub trait Base {
    /// Where the file, symlink or directory at `p` is stored. `""` is the root.
    fn get(&self, p: &str) -> Option<PathBuf>;
    /// The names in the directory at `p`.
    fn names(&self, p: &str) -> Result<BTreeSet<String>, FsError>;
}

/// `root/p`, if it exists and reaching it follows no symlink.
pub fn find(root: &Path, p: &str) -> Option<PathBuf> {
    let mut path = root.to_path_buf();
    let mut parts = p.split('/').filter(|part| !part.is_empty()).peekable();
    while let Some(part) = parts.next() {
        path.push(part);
        let m = std::fs::symlink_metadata(&path).ok()?;
        if parts.peek().is_some() && !m.is_dir() {
            return None;
        }
    }
    Some(path)
}

pub fn names(dir: &Path) -> Result<BTreeSet<String>, FsError> {
    std::fs::read_dir(dir)?
        .map(|e| {
            let name = e?.file_name().into_string();
            name.map_err(|n| FsError::BadLayer(format!("name is not UTF-8: {n:?}")))
        })
        .collect()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    File { exec: bool },
    Link,
    Dir,
    Other,
}

fn kind(path: Option<&Path>) -> Option<Kind> {
    let m = std::fs::symlink_metadata(path?).ok()?;
    Some(if m.is_dir() {
        Kind::Dir
    } else if m.is_file() {
        Kind::File { exec: m.permissions().mode() & 0o111 != 0 }
    } else if m.file_type().is_symlink() {
        Kind::Link
    } else {
        Kind::Other
    })
}

/// Whether two paths hold the same thing. Any two directories do: their contents are compared path by path.
fn same(a: Option<&Path>, b: Option<&Path>) -> Result<bool, FsError> {
    let (x, y) = (kind(a), kind(b));
    if x != y {
        return Ok(false);
    }
    let (Some(a), Some(b)) = (a, b) else { return Ok(true) };
    Ok(match x {
        Some(Kind::File { .. }) => {
            std::fs::metadata(a)?.len() == std::fs::metadata(b)?.len() && std::fs::read(a)? == std::fs::read(b)?
        }
        Some(Kind::Link) => std::fs::read_link(a)? == std::fs::read_link(b)?,
        Some(Kind::Other) => false,
        _ => true,
    })
}

fn join(dir: &str, name: &str) -> String {
    if dir.is_empty() {
        name.to_owned()
    } else {
        format!("{dir}/{name}")
    }
}

/// Add to `out` every path at or below `p` where the tree at `new` differs from `base`. `.git` is left out: each
/// agent's repository state is its own. `untouched` may answer for a file without looking at the base.
pub fn compare(
    base: &dyn Base,
    new: &Path,
    p: &str,
    untouched: &dyn Fn(&str) -> bool,
    out: &mut BTreeSet<String>,
) -> Result<(), FsError> {
    walk(base, new, p, false, untouched, out)
}

/// `in_dir`: the directory holding `p` is a real directory in the view, so what `untouched` says of `p` can be
/// believed (reached through a symlink, a moved file would still look as it did).
fn walk(
    base: &dyn Base,
    new: &Path,
    p: &str,
    in_dir: bool,
    untouched: &dyn Fn(&str) -> bool,
    out: &mut BTreeSet<String>,
) -> Result<(), FsError> {
    if in_dir && untouched(p) {
        return Ok(());
    }
    if p.split('/').any(|part| part == ".git") {
        return Ok(());
    }
    let (was, is) = (base.get(p), find(new, p));
    let (was_dir, is_dir) = (kind(was.as_deref()) == Some(Kind::Dir), kind(is.as_deref()) == Some(Kind::Dir));
    if !p.is_empty() && !same(was.as_deref(), is.as_deref())? {
        out.insert(p.to_owned());
    }
    let mut below = BTreeSet::new();
    if was_dir {
        below.extend(base.names(p)?);
    }
    if let (true, Some(dir)) = (is_dir, &is) {
        below.extend(names(dir)?);
    }
    for name in below {
        walk(base, new, &join(p, &name), is_dir, untouched, out)?;
    }
    Ok(())
}

enum Action {
    /// A file, symlink or (once empty) directory.
    Remove,
    /// Whatever the view has there.
    Copy,
    /// A file whose contents are a line merge.
    Write(Vec<u8>, bool),
}

#[derive(Default)]
pub struct Applied {
    pub changes: usize,
    /// Files changed on both sides, on different lines.
    pub merged: usize,
}

/// Whether everything in the repository directory `p` is something the view removes and nobody else touched.
fn emptied(base: &dyn Base, repo: &Path, p: &str, paths: &BTreeSet<String>) -> Result<bool, FsError> {
    let Some(dir) = find(repo, p) else { return Ok(true) };
    for name in names(&dir)? {
        let q = join(p, &name);
        let now = find(repo, &q);
        if !paths.contains(&q) || !same(now.as_deref(), base.get(&q).as_deref())? {
            return Ok(false);
        }
        if kind(now.as_deref()) == Some(Kind::Dir) && !emptied(base, repo, &q, paths)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A three-way line merge of regular text files, as git does. `None` when that is not what these are, or the same
/// lines changed on both sides.
fn merge_lines(was: Option<&Path>, now: Option<&Path>, new: &Path) -> Result<Option<(Vec<u8>, bool)>, FsError> {
    let (Some(was), Some(now)) = (was, now) else { return Ok(None) };
    let (Some(Kind::File { exec: was_exec }), Some(Kind::File { exec: now_exec }), Some(Kind::File { exec: new_exec })) =
        (kind(Some(was)), kind(Some(now)), kind(Some(new)))
    else {
        return Ok(None);
    };
    let (base, ours, theirs) = (std::fs::read(was)?, std::fs::read(now)?, std::fs::read(new)?);
    // As git does: anything with a NUL byte is binary and has no lines to merge.
    if [&base, &ours, &theirs].iter().any(|data| data.contains(&0)) {
        return Ok(None);
    }
    // Whichever side changed the executable bit wins.
    let exec = if new_exec == was_exec { now_exec } else { new_exec };
    Ok(diffy::merge_bytes(&base, &ours, &theirs).ok().map(|data| (data, exec)))
}

/// Apply the view's changes at `paths` to `repo`. `Err` inside lists the paths that cannot be merged, and then the
/// repository has not been written.
pub fn apply(
    base: &dyn Base,
    new: &Path,
    paths: &BTreeSet<String>,
    repo: &Path,
) -> Result<Result<Applied, Vec<String>>, FsError> {
    let (mut plan, mut conflicts, mut out) = (Vec::new(), Vec::new(), Applied::default());
    'paths: for p in paths {
        let (was, is, now) = (base.get(p), find(new, p), find(repo, p));
        // Unchanged by the agent, or the repository already has it.
        if same(is.as_deref(), was.as_deref())? || same(now.as_deref(), is.as_deref())? {
            continue;
        }
        let Some(is) = is else {
            match (kind(was.as_deref()), kind(now.as_deref())) {
                (_, None) => {}
                (Some(Kind::Dir), Some(Kind::Dir)) => plan.push((p, Action::Remove)),
                _ if same(now.as_deref(), was.as_deref())? => plan.push((p, Action::Remove)),
                _ => conflicts.push(p.clone()),
            }
            continue;
        };
        // A directory on the way that someone else deleted or replaced.
        for (i, _) in p.match_indices('/') {
            let above = &p[..i];
            let lost = match kind(find(repo, above).as_deref()) {
                Some(Kind::Dir) => false,
                None => kind(base.get(above).as_deref()) == Some(Kind::Dir),
                Some(_) => !paths.contains(above),
            };
            if lost {
                conflicts.push(p.clone());
                continue 'paths;
            }
        }
        if kind(now.as_deref()) == Some(Kind::Dir) {
            if emptied(base, repo, p, paths)? {
                plan.push((p, Action::Copy));
            } else {
                conflicts.push(p.clone());
            }
        } else if same(now.as_deref(), was.as_deref())? {
            plan.push((p, Action::Copy));
        } else if let Some((data, exec)) = merge_lines(was.as_deref(), now.as_deref(), &is)? {
            out.merged += 1;
            plan.push((p, Action::Write(data, exec)));
        } else {
            conflicts.push(p.clone());
        }
    }
    if !conflicts.is_empty() {
        return Ok(Err(conflicts));
    }
    out.changes = plan.len();
    // Removals deepest first, so that directories are empty by their turn; then the rest, parents first.
    for (p, _) in plan.iter().rev().filter(|(_, a)| matches!(a, Action::Remove)) {
        remove(&repo.join(p))?;
    }
    for (p, action) in &plan {
        match action {
            Action::Remove => {}
            Action::Copy => put(&new.join(p), &repo.join(p), None)?,
            Action::Write(data, exec) => put(&new.join(p), &repo.join(p), Some((data, *exec)))?,
        }
    }
    Ok(Ok(out))
}

/// Remove a file or symlink, or a directory if nothing is left in it (ignored files may be).
fn remove(path: &Path) -> Result<(), FsError> {
    if kind(Some(path)) == Some(Kind::Dir) {
        let _ = std::fs::remove_dir(path);
    } else {
        std::fs::remove_file(path)?;
    }
    Ok(())
}

/// Make `to` what `from` is, replacing a file in one step. An existing file keeps its permissions, apart from the
/// executable bits.
fn put(from: &Path, to: &Path, merged: Option<(&[u8], bool)>) -> Result<(), FsError> {
    let old = kind(Some(to));
    let mode = std::fs::symlink_metadata(from)?.permissions().mode() & 0o777;
    if kind(Some(from)) == Some(Kind::Dir) {
        if old.is_some_and(|k| k != Kind::Dir) {
            std::fs::remove_file(to)?;
        }
        if old != Some(Kind::Dir) {
            std::fs::create_dir(to)?;
            std::fs::set_permissions(to, std::fs::Permissions::from_mode(mode))?;
        }
        return Ok(());
    }
    if old == Some(Kind::Dir) {
        std::fs::remove_dir(to)?;
    }
    // A tracked file can sit under an ignored directory, which is not among the paths applied.
    if let Some(parent) = to.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = to.with_file_name(format!(".nodusfs-tmp-{}", std::process::id()));
    let _ = std::fs::remove_file(&tmp);
    if kind(Some(from)) == Some(Kind::Link) {
        std::os::unix::fs::symlink(std::fs::read_link(from)?, &tmp)?;
    } else {
        let exec = merged.map_or(mode & 0o111 != 0, |(_, exec)| exec);
        let mut keep = match old {
            Some(Kind::File { .. }) => std::fs::metadata(to)?.permissions().mode() & 0o777,
            _ => mode,
        };
        keep = if !exec {
            keep & !0o111
        } else if keep & 0o111 == 0 {
            keep | ((keep & 0o444) >> 2)
        } else {
            keep
        };
        match merged {
            Some((data, _)) => std::fs::write(&tmp, data)?,
            None => {
                std::fs::copy(from, &tmp)?;
            }
        }
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(keep))?;
    }
    std::fs::rename(&tmp, to)?;
    Ok(())
}
