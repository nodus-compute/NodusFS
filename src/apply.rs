// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! Bring what an agent changed in its view back into a live repository.
//!
//! The repository is the destination and may have moved on since the view was made: the user edited it, or another
//! agent's changes arrived. So every path is a three-way comparison of the view's starting tree (`base`), the view
//! (`new`) and the repository (`now`). All or nothing: one path that cannot be merged and nothing is written, and a
//! failure while writing puts back what was already written.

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

/// The names in a directory. One that is not UTF-8 cannot be merged: it is left alone, with a warning.
pub fn names(dir: &Path) -> Result<BTreeSet<String>, FsError> {
    let mut out = BTreeSet::new();
    for entry in std::fs::read_dir(dir)? {
        match entry?.file_name().into_string() {
            Ok(name) => out.insert(name),
            Err(name) => {
                say!("nodusfs: warning: left alone, the name is not UTF-8: {}", dir.join(name).display());
                false
            }
        };
    }
    Ok(out)
}

/// `find`, and the names on disk are exactly these: a case-insensitive filesystem also answers to other spellings,
/// which would make a rename that changes only case look like no change.
pub fn exact(found: Option<PathBuf>, p: &str) -> Option<PathBuf> {
    let found = found?;
    if cfg!(target_os = "macos") {
        let mut at = found.as_path();
        for _ in p.split('/') {
            let (dir, name) = (at.parent()?, at.file_name()?);
            if !std::fs::read_dir(dir).ok()?.any(|e| e.is_ok_and(|e| e.file_name() == name)) {
                return None;
            }
            at = dir;
        }
    }
    Some(found)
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
    let (in_base, in_new) = (base.get(p).is_some(), find(new, p).is_some());
    walk(base, new, p, (in_base, in_new), false, untouched, out)
}

/// `listed`: whether each side's directory listing names `p`, exactly as spelled. `in_dir`: the directory holding `p`
/// is a real directory in the view, so what `untouched` says of `p` can be believed (reached through a symlink, a
/// moved file would still look as it did).
fn walk(
    base: &dyn Base,
    new: &Path,
    p: &str,
    listed: (bool, bool),
    in_dir: bool,
    untouched: &dyn Fn(&str) -> bool,
    out: &mut BTreeSet<String>,
) -> Result<(), FsError> {
    if in_dir && listed == (true, true) && untouched(p) {
        return Ok(());
    }
    if p.split('/').any(|part| part == ".git") {
        return Ok(());
    }
    let was = base.get(p).filter(|_| listed.0);
    let is = find(new, p).filter(|_| listed.1);
    let (was_dir, is_dir) = (kind(was.as_deref()) == Some(Kind::Dir), kind(is.as_deref()) == Some(Kind::Dir));
    if !p.is_empty() && !same(was.as_deref(), is.as_deref())? {
        out.insert(p.to_owned());
    }
    let before = if was_dir { base.names(p)? } else { BTreeSet::new() };
    let after = match &is {
        Some(dir) if is_dir => names(dir)?,
        _ => BTreeSet::new(),
    };
    for name in before.union(&after) {
        let listed = (before.contains(name), after.contains(name));
        walk(base, new, &join(p, name), listed, is_dir, untouched, out)?;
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
    /// Files where both sides added lines at the same spot, and both additions were kept.
    pub both: Vec<String>,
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

/// Longer than any line of conflict markers a real file holds.
const MARKER: usize = 64;

/// Where both sides only added lines at the same spot, keep both: `ours` (already in the repository) first. `None` if
/// any conflicting region changed or removed a line. Not for JSON or lock files, which two additions can break.
fn keep_both(p: &str, sides: [&[u8]; 3]) -> Option<Vec<u8>> {
    let name = p.rsplit('/').next().unwrap_or(p);
    let marked = |data: &[u8]| data.windows(MARKER).any(|w| [b'<', b'|', b'=', b'>'].iter().any(|&c| w.iter().all(|&b| b == c)));
    // A last line without a newline would be joined to what follows it.
    let unfinished = |data: &[u8]| !data.is_empty() && !data.ends_with(b"\n");
    if name.ends_with(".json") || name.contains("lock") || sides.iter().any(|d| unfinished(d) || marked(d)) {
        return None;
    }
    let [base, ours, theirs] = sides;
    let conflicted = diffy::MergeOptions::new().set_conflict_marker_length(MARKER).merge_bytes(base, ours, theirs).err()?;
    // Which part of a conflict the next line belongs to: outside one, ours, original, theirs.
    let (mut out, mut part) = (Vec::new(), 0);
    for line in conflicted.split_inclusive(|&b| b == b'\n') {
        let marker = line.len() > MARKER && line[1..MARKER].iter().all(|&b| b == line[0]);
        match (part, line.first()) {
            (0, Some(b'<')) if marker => part = 1,
            (1, Some(b'|')) if marker => part = 2,
            (2, Some(b'=')) if marker => part = 3,
            (3, Some(b'>')) if marker => part = 0,
            // A line in the original: something there was changed or removed, so this is not only two additions.
            (2, _) => return None,
            _ => out.extend_from_slice(line),
        }
    }
    Some(out)
}

/// Contents, executable bit, and whether two additions were kept.
type Merged = (Vec<u8>, bool, bool);

/// A three-way line merge of regular text files, as git does. `None` when that is not what these are, or the same
/// lines changed on both sides. With `strict` off, two additions at the same spot are not a conflict.
fn merge_lines(p: &str, was: Option<&Path>, now: Option<&Path>, new: &Path, strict: bool) -> Result<Option<Merged>, FsError> {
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
    Ok(match diffy::merge_bytes(&base, &ours, &theirs) {
        Ok(data) => Some((data, exec, false)),
        Err(_) if !strict => keep_both(p, [&base, &ours, &theirs]).map(|data| (data, exec, true)),
        Err(_) => None,
    })
}

/// What is at a path, cheap to compare: a save by anyone else changes it. Directories only by kind, since applying
/// changes their times.
fn stamp(path: Option<&Path>) -> Option<[i64; 5]> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::symlink_metadata(path?).ok()?;
    if m.is_dir() {
        return Some([0; 5]);
    }
    Some([m.ino() as i64, m.size() as i64, m.mtime(), m.mtime_nsec(), i64::from(m.mode())])
}

/// What was at each written path, to put back if writing fails.
struct Undo {
    dir: PathBuf,
    done: Vec<(PathBuf, Before)>,
    saved: usize,
}

enum Before {
    Nothing,
    File(PathBuf),
    Link(PathBuf),
    Dir(std::fs::Permissions),
}

impl Undo {
    fn note(&mut self, path: &Path) -> Result<(), FsError> {
        let before = match kind(Some(path)) {
            None => Before::Nothing,
            Some(Kind::Dir) => Before::Dir(std::fs::symlink_metadata(path)?.permissions()),
            Some(Kind::Link) => Before::Link(std::fs::read_link(path)?),
            Some(_) => {
                std::fs::create_dir_all(&self.dir)?;
                self.saved += 1;
                let copy = self.dir.join(self.saved.to_string());
                std::fs::copy(path, &copy)?;
                Before::File(copy)
            }
        };
        self.done.push((path.to_path_buf(), before));
        Ok(())
    }

    /// Newest first. Carries on past errors, so that as much as possible is put back.
    fn run(&self) -> bool {
        let mut whole = true;
        for (path, before) in self.done.iter().rev() {
            let now = kind(Some(path));
            if matches!(before, Before::Dir(_)) && now == Some(Kind::Dir) {
                continue;
            }
            let cleared = match now {
                None => Ok(()),
                Some(Kind::Dir) => std::fs::remove_dir(path),
                Some(_) => std::fs::remove_file(path),
            };
            let restored = cleared.and_then(|()| match before {
                Before::Nothing => Ok(()),
                Before::File(copy) => std::fs::copy(copy, path).map(drop),
                Before::Link(target) => std::os::unix::fs::symlink(target, path),
                Before::Dir(mode) => std::fs::create_dir(path).and_then(|()| std::fs::set_permissions(path, mode.clone())),
            });
            whole &= restored.is_ok();
        }
        whole
    }
}

/// Apply the view's changes at `paths` to `repo`. `Err` inside lists the paths that cannot be merged, and then the
/// repository has not been written. `undo` is a directory to keep originals in while writing.
pub fn apply(
    base: &dyn Base,
    new: &Path,
    paths: &BTreeSet<String>,
    repo: &Path,
    undo: &Path,
    strict: bool,
) -> Result<Result<Applied, Vec<String>>, FsError> {
    let (mut plan, mut conflicts, mut out) = (Vec::new(), Vec::new(), Applied::default());
    'paths: for p in paths {
        let (was, is, now) = (exact(base.get(p), p), exact(find(new, p), p), exact(find(repo, p), p));
        // Taken before anything reads the file, so that a save from here on is noticed.
        let seen = stamp(now.as_deref());
        if kind(is.as_deref()) == Some(Kind::Other) {
            say!("nodusfs: warning: not copied back, it is a socket, FIFO or device: {p}");
            continue;
        }
        // Unchanged by the agent, or the repository already has it.
        if same(is.as_deref(), was.as_deref())? || same(now.as_deref(), is.as_deref())? {
            continue;
        }
        let Some(is) = is else {
            match (kind(was.as_deref()), kind(now.as_deref())) {
                (_, None) => {}
                (Some(Kind::Dir), Some(Kind::Dir)) => plan.push((p, seen, Action::Remove)),
                _ if same(now.as_deref(), was.as_deref())? => plan.push((p, seen, Action::Remove)),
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
                plan.push((p, seen, Action::Copy));
            } else {
                conflicts.push(p.clone());
            }
        } else if same(now.as_deref(), was.as_deref())? {
            plan.push((p, seen, Action::Copy));
        } else if let Some((data, exec, both)) = merge_lines(p, was.as_deref(), now.as_deref(), &is, strict)? {
            out.merged += 1;
            if both {
                out.both.push(p.clone());
            }
            plan.push((p, seen, Action::Write(data, exec)));
        } else {
            conflicts.push(p.clone());
        }
    }
    // Asked for, not left to the kernel: in its user namespace this process may write where the user may not.
    for (p, _, _) in &plan {
        let to = repo.join(p);
        let dir = to.ancestors().skip(1).find_map(|a| std::fs::symlink_metadata(a).ok());
        if dir.is_some_and(|m| m.permissions().mode() & 0o222 == 0) {
            conflicts.push(format!("{p} (its directory is read-only)"));
        }
    }
    if !conflicts.is_empty() {
        return Ok(Err(conflicts));
    }
    out.changes = plan.len();
    let mut undo = Undo { dir: undo.to_path_buf(), done: Vec::new(), saved: 0 };
    let written = (|| -> Result<(), FsError> {
        // Removals deepest first, so that directories are empty by their turn; then the rest, parents first.
        let removals = plan.iter().rev().filter(|(_, _, a)| matches!(a, Action::Remove));
        let puts = plan.iter().filter(|(_, _, a)| !matches!(a, Action::Remove));
        for (p, seen, action) in removals.chain(puts) {
            let to = repo.join(p);
            let now = stamp(exact(find(repo, p), p).as_deref());
            // A directory in the way has been emptied and removed by now.
            if now != *seen && !(*seen == Some([0; 5]) && now.is_none()) {
                return Err(FsError::Conflict(format!("{p} changed while it was being merged")));
            }
            let missing: Vec<&Path> = to.ancestors().skip(1).take_while(|a| kind(Some(a)).is_none()).collect();
            for dir in missing.into_iter().rev() {
                undo.note(dir)?;
                std::fs::create_dir(dir)?;
            }
            undo.note(&to)?;
            match action {
                Action::Remove => remove(&to)?,
                Action::Copy => put(&new.join(p), &to, None)?,
                Action::Write(data, exec) => put(&new.join(p), &to, Some((data, *exec)))?,
            }
        }
        Ok(())
    })();
    if let Err(e) = written {
        let whole = undo.run();
        let state = if whole { "the repository is as it was" } else { "some files could not be put back" };
        return Err(FsError::BadLayer(format!("{e}; {state} (originals in {})", undo.dir.display())));
    }
    let _ = std::fs::remove_dir_all(&undo.dir);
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
    let tmp = to.with_file_name(format!(".nodusfs-tmp-{}", std::process::id()));
    let _ = std::fs::remove_file(&tmp);
    let staged = stage(from, to, &tmp, old, mode, merged).and_then(|()| Ok(std::fs::rename(&tmp, to)?));
    if staged.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    staged
}

/// Write what will replace `to` at `tmp`.
fn stage(
    from: &Path,
    to: &Path,
    tmp: &Path,
    old: Option<Kind>,
    mode: u32,
    merged: Option<(&[u8], bool)>,
) -> Result<(), FsError> {
    if kind(Some(from)) == Some(Kind::Link) {
        std::os::unix::fs::symlink(std::fs::read_link(from)?, tmp)?;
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
            Some((data, _)) => std::fs::write(tmp, data)?,
            None => {
                std::fs::copy(from, tmp)?;
            }
        }
        std::fs::set_permissions(tmp, std::fs::Permissions::from_mode(keep))?;
    }
    Ok(())
}
