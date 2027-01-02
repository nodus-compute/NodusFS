// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! `nodusfs run`: one command in its own view of a repository, its changes merged back when it succeeds.
//!
//! On Linux the view is an overlayfs over a snapshot kept in the store, mounted at the repository's own path for the
//! command and its children, so that absolute paths into the repository stay inside the view. No root needed. On
//! macOS the view is an APFS clone in the store; the command starts there, and the real repository is read-only to it.

use crate::apply::{self, Base};
use crate::FsError;
use std::collections::BTreeSet;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};

fn bad(msg: impl Into<String>) -> FsError {
    FsError::BadLayer(msg.into())
}

/// How a run behaves beyond where it runs.
#[derive(Clone, Default)]
pub struct Options {
    /// A shell command that must succeed, on the repository with the changes merged in, before they are merged.
    pub check: Option<String>,
    /// Which argument of the command is the task: after a failed check, what it said is added to it.
    pub task_arg: Option<usize>,
    /// How many times to run the command again, on the updated repository, after its changes conflict.
    pub retries: u32,
    /// Treat two additions at the same spot as a conflict, as git does, instead of keeping both.
    pub strict: bool,
    /// macOS: let the command write to the real repository by absolute path.
    pub allow_repo_writes: bool,
}

/// The repository (default: the git repository around `cwd`) and the store (default: one per repository, under
/// `~/.local/state/nodusfs`), both canonical.
fn locate(repo: Option<PathBuf>, store: Option<PathBuf>, cwd: &Path) -> Result<(PathBuf, PathBuf), FsError> {
    let repo = match repo {
        Some(repo) => repo.canonicalize().map_err(|e| bad(format!("{}: {e}", repo.display())))?,
        None => cwd
            .ancestors()
            .find(|d| d.join(".git").exists())
            .map(Path::to_path_buf)
            .ok_or_else(|| bad("not in a git repository: pass --repo DIR"))?,
    };
    let store = match store {
        Some(store) => store,
        None => default_store(&repo)?,
    };
    std::fs::create_dir_all(&store)?;
    let store = store.canonicalize()?;
    if store.starts_with(&repo) {
        return Err(bad("the store cannot be inside the repository"));
    }
    // Checked now, not after the agent has done its work: a relative git directory does not resolve from a view.
    let link = std::fs::read_to_string(repo.join(".git")).unwrap_or_default();
    if link.strip_prefix("gitdir: ").is_some_and(|d| Path::new(d.trim()).is_relative()) {
        return Err(bad("this repository is a submodule: run from the repository that contains it"));
    }
    Ok((repo, store))
}

fn timestamp() -> String {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    format!("{}-{}", now.as_secs(), std::process::id())
}

/// Run `cmd` for `repo`, keeping working state in `store`. Returns the exit status to pass on: the command's own if it
/// failed, 3 if its changes could not be merged.
pub fn run(repo: Option<PathBuf>, store: Option<PathBuf>, cmd: &[String], options: Options) -> Result<i32, FsError> {
    // First, while the process still has one thread.
    #[cfg(target_os = "linux")]
    crate::fork::enter_namespace()?;
    let cwd = std::env::current_dir()?.canonicalize()?;
    let (repo, store) = locate(repo, store, &cwd)?;
    let inside = cwd.strip_prefix(&repo).unwrap_or(Path::new("")).to_path_buf();
    if repo.join(".git").is_file() {
        say!(
            "nodusfs: warning: {} is a linked worktree: its git directory is outside it, so the agent's git \
             commands act on the real repository",
            repo.display()
        );
    }
    let first = timestamp();
    let mut cmd = cmd.to_vec();
    let task = options.task_arg.and_then(|i| cmd.get(i).map(|task| (i, task.clone())));
    let mut earlier: Vec<(&str, std::ffi::OsString)> = Vec::new();
    let mut attempt = 0;
    loop {
        // Runs that conflicted take turns: two of them working at once on the same files would conflict again.
        let _turn = if attempt > 0 { Some(crate::gc::lock_queue(&store, "RETRY")?) } else { None };
        let id = if attempt == 0 { first.clone() } else { format!("{first}-retry{attempt}") };

        // Other agents start and merge while this one works; the lock keeps either from seeing the other half done.
        let lock = crate::gc::lock_store_wait(&store)?;
        let view = View::new(&repo, &store, &store.join("runs").join(&id))?;
        drop(lock);
        if STOP.load(Ordering::SeqCst) {
            view.discard()?;
            return Ok(3);
        }
        say!("nodusfs: working in {}", view.dir.display());

        let status = view.command(&cmd, &repo, &inside, &earlier, &options)?;

        // Held until the changes are merged, so that what was checked is what arrives.
        let _turn_to_check = options.check.as_ref().map(|_| crate::gc::lock_queue(&store, "CHECK")).transpose()?;
        let merged = (|| -> Result<Outcome, FsError> {
            let rejected = match &options.check {
                Some(check) if status.success() => failed_check(&view, &repo, &store, &id, check, &options)?,
                _ => None,
            };
            let _lock = crate::gc::lock_store_wait(&store)?;
            merge_back(&view, &repo, &store, &id, status, rejected, &options)
        })();
        let outcome = match merged {
            Ok(outcome) => outcome,
            Err(e) => {
                say!("nodusfs: {e}");
                say!("nodusfs: nothing was discarded: what the agent wrote is under {}", view.dir.display());
                return Ok(1);
            }
        };
        view.discard()?;
        match outcome {
            Outcome::Merged => return Ok(0),
            Outcome::Failed(code) => return Ok(code),
            Outcome::Conflict(branch) | Outcome::Rejected(branch, _) if attempt >= options.retries => {
                let _ = branch;
                return Ok(3);
            }
            _ if STOP.load(Ordering::SeqCst) => return Ok(3),
            Outcome::Conflict(branch) => earlier = branch.into_iter().map(|b| ("NODUSFS_PREVIOUS", b.into())).collect(),
            Outcome::Rejected(branch, log) => {
                earlier = branch.into_iter().map(|b| ("NODUSFS_PREVIOUS", b.into())).collect();
                if let Some((i, task)) = &task {
                    let check = options.check.as_deref().unwrap_or_default();
                    cmd[*i] = format!(
                        "{task}\n\nAn earlier attempt at this failed `{check}` once merged with other changes. \
                         The end of its output:\n\n{}",
                        tail(&log)
                    );
                }
                earlier.push(("NODUSFS_CHECK_LOG", log.into()));
            }
        }
        attempt += 1;
        say!("nodusfs: running it again on the updated repository ({attempt} of {})", options.retries);
    }
}

enum Outcome {
    Merged,
    /// Nothing was merged; the branch holding the work, if one could be made.
    Conflict(Option<String>),
    Failed(i32),
    /// The check failed with the changes merged in: the branch holding the work, and what the check said.
    Rejected(Option<String>, PathBuf),
}

/// Merge the view's changes into a fresh view of the repository and run the check there. The log, if it failed.
fn failed_check(
    view: &View,
    repo: &Path,
    store: &Path,
    id: &str,
    check: &str,
    options: &Options,
) -> Result<Option<PathBuf>, FsError> {
    let mut paths = view.changes()?;
    drop_ignored(repo, view.root(), &mut paths)?;
    if paths.is_empty() {
        return Ok(None);
    }
    let lock = crate::gc::lock_store_wait(store)?;
    let candidate = View::new(repo, store, &store.join("runs").join(format!("{id}-check")))?;
    drop(lock);
    let undo = store.join("undo").join(format!("{id}-check"));
    // Changes that conflict are not checked: merging them for real says so.
    let failed = match apply::apply(view, view.root(), &paths, candidate.root(), &undo, options.strict)? {
        Err(_) => None,
        Ok(_) => {
            let log = store.join("checks").join(format!("{id}.log"));
            std::fs::create_dir_all(store.join("checks"))?;
            say!("nodusfs: checking the changes: {check}");
            let mut cmd: Vec<String> = ["sh", "-c", "exec >\"$0\" 2>&1; eval \"$1\""].map(String::from).into();
            cmd.push(log.to_str().ok_or_else(|| bad("the store's path is not UTF-8"))?.to_owned());
            cmd.push(check.to_owned());
            (!candidate.command(&cmd, repo, Path::new(""), &[], options)?.success()).then_some(log)
        }
    };
    candidate.discard()?;
    Ok(failed)
}

/// The last few thousand bytes of a file, as text.
fn tail(path: &Path) -> String {
    let data = std::fs::read(path).unwrap_or_default();
    String::from_utf8_lossy(&data[data.len().saturating_sub(4000)..]).into_owned()
}

fn merge_back(
    view: &View,
    repo: &Path,
    store: &Path,
    id: &str,
    status: std::process::ExitStatus,
    rejected: Option<PathBuf>,
    options: &Options,
) -> Result<Outcome, FsError> {
    // First, so that commits survive whatever goes wrong with the files.
    keep_commits(repo, view.root(), &format!("nodusfs/{id}"))?;
    let mut paths = view.changes()?;
    drop_ignored(repo, view.root(), &mut paths)?;
    let code = if ENDING.load(Ordering::SeqCst) { None } else { status.code() };
    if let (Some(0), Some(log)) = (code, rejected) {
        say!("nodusfs: the check failed, nothing merged; its output is in {}", log.display());
        return Ok(Outcome::Rejected(keep_work(view, &paths, repo, store, id)?, log));
    }
    Ok(match code {
        Some(0) => match apply::apply(view, view.root(), &paths, repo, &store.join("undo").join(id), options.strict)? {
            Ok(done) => {
                let both = if done.both.is_empty() {
                    String::new()
                } else {
                    format!("; kept both additions in {}", done.both.join(", "))
                };
                say!("nodusfs: {} paths changed in {} ({} line-merged{both})", done.changes, repo.display(), done.merged);
                Outcome::Merged
            }
            Err(conflicts) => {
                say!("nodusfs: conflict, nothing merged: {}", conflicts.join(", "));
                Outcome::Conflict(keep_work(view, &paths, repo, store, id)?)
            }
        },
        code => {
            say!("nodusfs: the command failed, nothing merged");
            keep_work(view, &paths, repo, store, id)?;
            Outcome::Failed(code.unwrap_or(1))
        }
    })
}

/// One `run` of `cmd` for each line of `tasks`, `jobs` at a time, each with its own log. The task replaces `{}` in the
/// command, or is added as its last argument. Returns 0 if all of them were merged.
pub fn swarm(
    repo: Option<PathBuf>,
    store: Option<PathBuf>,
    tasks: &Path,
    cmd: &[String],
    jobs: usize,
    options: Options,
) -> Result<i32, FsError> {
    let text = std::fs::read_to_string(tasks).map_err(|e| bad(format!("{}: {e}", tasks.display())))?;
    let tasks: Vec<&str> = text.lines().map(str::trim).filter(|l| !l.is_empty() && *l != "#" && !l.starts_with("# ")).collect();
    let cwd = std::env::current_dir()?.canonicalize()?;
    let (repo, store) = locate(repo, store, &cwd)?;
    let logs = store.join("swarm").join(timestamp());
    std::fs::create_dir_all(&logs)?;
    let exe = std::env::current_exe()?;
    // A check that fails before any agent has worked would fail every task.
    if let Some(check) = &options.check {
        say!("nodusfs: checking the repository as it is: {check}");
        let log = std::fs::File::create(logs.join("check.log"))?;
        let mut sh = Command::new("sh");
        sh.args(["-c", check]).current_dir(&repo).stdin(Stdio::null()).stdout(log.try_clone()?).stderr(log);
        if !sh.status()?.success() {
            return Err(bad(format!("the check fails before any change, see {}", logs.join("check.log").display())));
        }
    }
    watch(&SIGNALS);
    say!("nodusfs: {} tasks, {jobs} at a time, logs in {}", tasks.len(), logs.display());

    let one = |n: usize, task: &str| -> Result<bool, FsError> {
        let log = logs.join(format!("{n}.log"));
        let out = std::fs::File::create(&log)?;
        let mut args: Vec<String> = cmd.iter().map(|a| a.replace("{}", task)).collect();
        if !cmd.iter().any(|a| a.contains("{}")) {
            args.push(task.to_owned());
        }
        let mut run = Command::new(&exe);
        run.arg("run").arg("--repo").arg(&repo).arg("--store").arg(&store);
        run.arg("--retry").arg(options.retries.to_string());
        if options.allow_repo_writes {
            run.arg("--allow-repo-writes");
        }
        if options.strict {
            run.arg("--strict");
        }
        if let Some(check) = &options.check {
            let holds = cmd.iter().position(|a| a.contains("{}")).unwrap_or(cmd.len());
            run.arg("--check").arg(check).arg("--task-arg").arg(holds.to_string());
        }
        run.arg("--").args(&args).stdin(Stdio::null()).stdout(out.try_clone()?).stderr(out);
        say!("nodusfs: [{n}] started: {task}");
        let status = run.status()?;
        let said = String::from_utf8_lossy(&std::fs::read(&log)?).into_owned();
        let last = |start: &str| said.lines().rev().find(|l| l.starts_with(start));
        match status.code() {
            Some(0) => {
                let what = last("nodusfs: ").and_then(|l| l.strip_prefix("nodusfs: ")).unwrap_or_default();
                say!("nodusfs: [{n}] merged: {what}");
            }
            Some(3) if last("nodusfs: conflict").or_else(|| last("nodusfs: the check failed")).is_some() => {
                let why = if last("nodusfs: conflict") > last("nodusfs: the check failed") { "conflict" } else { "failed the check" };
                say!("nodusfs: [{n}] {why}: {task}");
                if let Some(how) = last("nodusfs: to merge them yourself") {
                    say!("{how}");
                }
            }
            _ => say!("nodusfs: [{n}] failed, see {}", log.display()),
        }
        Ok(status.success())
    };

    let (next, merged) = (AtomicUsize::new(0), AtomicUsize::new(0));
    std::thread::scope(|scope| {
        for _ in 0..jobs.clamp(1, tasks.len().max(1)) {
            scope.spawn(|| {
                while !STOP.load(Ordering::SeqCst) {
                    let i = next.fetch_add(1, Ordering::SeqCst);
                    let Some(task) = tasks.get(i) else { break };
                    match one(i + 1, task) {
                        Ok(true) => {
                            merged.fetch_add(1, Ordering::SeqCst);
                        }
                        Ok(false) => {}
                        Err(e) => say!("nodusfs: [{}] {e}", i + 1),
                    }
                }
            });
        }
    });
    let merged = merged.into_inner();
    say!("nodusfs: {merged} of {} tasks merged into {}", tasks.len(), repo.display());
    Ok(i32::from(merged != tasks.len()))
}

fn default_store(repo: &Path) -> Result<PathBuf, FsError> {
    let state = std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|h| Path::new(&h).join(".local/state")))
        .ok_or_else(|| bad("HOME is not set: pass --store DIR"))?;
    let hash = crate::chunk::addr_of(repo.as_os_str().as_encoded_bytes());
    Ok(state.join("nodusfs").join(&hash[..16]))
}

/// Keep work that was not merged: as files in the store and, in a git repository, as a branch to apply by hand.
fn keep_work(view: &View, paths: &BTreeSet<String>, repo: &Path, store: &Path, id: &str) -> Result<Option<String>, FsError> {
    save(view, paths, &store.join("saved").join(id))?;
    if paths.is_empty() || !repo.join(".git").exists() {
        return Ok(None);
    }
    // Beside the `nodusfs/<id>/` branches of the agent's own commits, so neither can be in the other's way.
    let branch = format!("nodusfs/{id}-changes");
    let index = store.join("saved").join(id).join("index");
    let made = commit_work(view, paths, repo, &index, &branch);
    let _ = std::fs::remove_file(index);
    match made {
        Ok(true) => {
            say!("nodusfs: (commit what is uncommitted in those files first; do not discard it)");
            say!("nodusfs: to merge them yourself: git cherry-pick --no-commit {branch}");
            return Ok(Some(branch));
        }
        Ok(false) => {}
        Err(e) => say!("nodusfs: warning: no branch for them, only the files above: {e}"),
    }
    Ok(None)
}

/// Put `branch` on two commits: the files the agent started from, then what it made of them, so that cherry-picking
/// the last one applies the agent's changes and nothing else. Neither the repository's index nor its files are touched.
fn commit_work(view: &View, paths: &BTreeSet<String>, repo: &Path, index: &Path, branch: &str) -> Result<bool, FsError> {
    let run = |args: &[&str]| -> Result<String, FsError> {
        let out = git(repo, args).env("GIT_INDEX_FILE", index).stderr(Stdio::inherit()).output()?;
        if !out.status.success() {
            return Err(bad(format!("git {} failed", args[0])));
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
    };
    // A branch built here cannot hold changes inside a submodule: those are only in the saved files.
    let modules: Vec<String> = git_lines(repo, &["ls-files", "--stage"])
        .iter()
        .filter_map(|l| l.starts_with("160000 ").then(|| l.split_once('\t')).flatten())
        .map(|(_, path)| path.to_owned())
        .collect();
    let inside = |p: &String| modules.iter().any(|m| p.strip_prefix(m.as_str()).is_some_and(|r| r.is_empty() || r.starts_with('/')));
    let all = paths.len();
    let paths: BTreeSet<String> = paths.iter().filter(|p| !inside(p)).cloned().collect();
    if paths.len() != all {
        say!("nodusfs: changes inside submodules are only in the saved files, not on the branch");
    }
    let paths = &paths;
    let head = git_lines(repo, &["rev-parse", "--verify", "-q", "HEAD"]).pop();
    if let Some(head) = &head {
        run(&["read-tree", head])?;
    }
    let commit = |parent: Option<&str>, message: &str| -> Result<String, FsError> {
        let tree = run(&["write-tree"])?;
        let mut args = vec!["-c", "user.name=nodusfs", "-c", "user.email=nodusfs@localhost"];
        args.extend(["commit-tree", &tree, "-m", message]);
        if let Some(parent) = parent {
            args.extend(["-p", parent]);
        }
        run(&args)
    };
    let stage = |at: &dyn Fn(&str) -> Option<PathBuf>| -> Result<(), FsError> {
        let mut add = Vec::new();
        // Removals first: a directory may have become a file, or a file a directory.
        for p in paths {
            let found = at(p).and_then(|f| std::fs::symlink_metadata(&f).ok().map(|m| (f, m)));
            match found {
                Some((f, m)) if m.is_file() => {
                    let mode = if m.permissions().mode() & 0o111 != 0 { "100755" } else { "100644" };
                    add.push((p, f, mode));
                }
                Some((f, m)) if m.file_type().is_symlink() => add.push((p, f, "120000")),
                _ => {
                    run(&["update-index", "--force-remove", "--", p])?;
                }
            }
        }
        for (p, file, mode) in add {
            let sha = if mode == "120000" {
                let mut child = git(repo, &["hash-object", "-w", "--stdin"]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?;
                let target = std::fs::read_link(&file)?;
                let mut stdin = child.stdin.take().ok_or_else(|| bad("git hash-object: no stdin"))?;
                std::io::Write::write_all(&mut stdin, target.as_os_str().as_encoded_bytes())?;
                drop(stdin);
                String::from_utf8_lossy(&child.wait_with_output()?.stdout).trim().to_owned()
            } else {
                let file = file.to_str().ok_or_else(|| bad("a path that is not UTF-8"))?;
                run(&["hash-object", "-w", &format!("--path={p}"), file])?
            };
            run(&["update-index", "--add", "--replace", "--cacheinfo", &format!("{mode},{sha},{p}")])?;
        }
        Ok(())
    };
    stage(&|p| apply::exact(view.get(p), p))?;
    let start = commit(head.as_deref(), "nodusfs: what the agent started from")?;
    stage(&|p| apply::exact(apply::find(view.root(), p), p))?;
    let done = commit(Some(&start), "nodusfs: what the agent changed")?;
    // Only directories differed: nothing git can hold.
    if git(repo, &["diff", "--quiet", &start, &done]).status()?.success() {
        return Ok(false);
    }
    run(&["update-ref", &format!("refs/heads/{branch}"), &done])?;
    Ok(true)
}

/// Copy what the view changed to `to`, so that work which was not merged is not lost.
fn save(view: &View, paths: &BTreeSet<String>, to: &Path) -> Result<(), FsError> {
    let mut removed = String::new();
    for p in paths {
        let Some(from) = apply::exact(apply::find(view.root(), p), p) else {
            removed.push_str(p);
            removed.push('\n');
            continue;
        };
        let dest = to.join("files").join(p);
        let m = std::fs::symlink_metadata(&from)?;
        std::fs::create_dir_all(dest.parent().unwrap_or(to))?;
        if m.is_dir() {
            std::fs::create_dir_all(&dest)?;
        } else if m.is_file() {
            std::fs::copy(&from, &dest)?;
        } else if m.file_type().is_symlink() {
            std::os::unix::fs::symlink(std::fs::read_link(&from)?, &dest)?;
        }
    }
    if !paths.is_empty() {
        std::fs::create_dir_all(to)?;
        std::fs::write(to.join("removed"), removed)?;
        say!("nodusfs: this agent's changes are in {}", to.display());
    }
    Ok(())
}

fn git(dir: &Path, args: &[&str]) -> Command {
    let mut c = Command::new("git");
    // The view's configuration is the agent's to write: nothing in it gets to start a program here.
    c.args(["-c", "core.fsmonitor=false", "-C"]).arg(dir).args(args);
    c
}

fn git_lines(dir: &Path, args: &[&str]) -> Vec<String> {
    let out = git(dir, args).stderr(Stdio::null()).output();
    let text = out.map(|o| String::from_utf8_lossy(&o.stdout).into_owned()).unwrap_or_default();
    text.lines().map(str::to_owned).collect()
}

/// Commits the agent made would go with its view: fetch every ref that names one the repository does not have into a
/// branch under `prefix`, in the repository and in its submodules.
fn keep_commits(repo: &Path, view: &Path, prefix: &str) -> Result<(), FsError> {
    if !repo.join(".git").exists() || !view.join(".git").exists() {
        return Ok(());
    }
    let mut refs: Vec<(String, String)> = git_lines(view, &["for-each-ref", "--format=%(if)%(*objectname)%(then)%(*objectname)%(else)%(objectname)%(end) %(refname)"])
        .iter()
        .filter_map(|l| l.split_once(' ').map(|(a, b)| (a.to_owned(), b.to_owned())))
        .filter(|(_, name)| !name.starts_with("refs/remotes/"))
        .collect();
    refs.extend(git_lines(view, &["rev-parse", "--verify", "-q", "HEAD"]).pop().map(|sha| (sha, "HEAD".to_owned())));
    let mut kept = std::collections::HashSet::new();
    // `HEAD` last: it is named only if no branch holds its commit.
    for (sha, name) in refs {
        let known = git(repo, &["cat-file", "-e", &sha]).stderr(Stdio::null()).status()?.success();
        if known || !kept.insert(sha.clone()) {
            continue;
        }
        let short = name.strip_prefix("refs/heads/").or_else(|| name.strip_prefix("refs/")).unwrap_or("detached");
        let short = if short == "HEAD" { "detached" } else { short };
        let branch = format!("{prefix}/{short}");
        let fetched = git(repo, &["fetch", "-q", "--no-tags", "--no-recurse-submodules"]).arg(view).arg(&name).status()?;
        if !fetched.success() || !git(repo, &["update-ref", &format!("refs/heads/{branch}"), &sha]).status()?.success() {
            return Err(bad(format!("could not keep the agent's commits ({name} in {})", view.display())));
        }
        say!("nodusfs: the agent's commits are on branch {branch} of {}", repo.display());
    }
    // Mode 160000: a submodule.
    for line in git_lines(view, &["ls-files", "--stage"]) {
        if let Some((_, path)) = line.starts_with("160000 ").then(|| line.split_once('\t')).flatten() {
            keep_commits(&repo.join(path), &view.join(path), prefix)?;
        }
    }
    Ok(())
}

/// Leave out what git ignores and does not track, as the agent's `.gitignore` has it: build outputs and installed
/// packages belong to the view that made them.
fn drop_ignored(repo: &Path, view: &Path, paths: &mut BTreeSet<String>) -> Result<(), FsError> {
    if !repo.join(".git").exists() || paths.is_empty() {
        return Ok(());
    }
    // Git cannot be asked about a path behind a symlink, so each is asked about where it really is: what the view
    // has, in the view; what it took away or turned from a directory into something else, in the repository.
    let (mut there, mut gone) = (Vec::new(), Vec::new());
    for p in paths.iter() {
        let (new, old) = (apply::find(view, p), apply::find(repo, p));
        let is_dir = |f: &Option<PathBuf>| f.as_ref().is_some_and(|f| f.is_dir() && !f.is_symlink());
        if new.is_some() {
            there.push((p.as_str(), is_dir(&new)));
        }
        if old.is_some() && (new.is_none() || (is_dir(&old) && !is_dir(&new))) {
            gone.push((p.as_str(), is_dir(&old)));
        }
    }
    let mut ignored = ignored_in(view, &there)?;
    ignored.extend(ignored_in(repo, &gone)?);
    let mut tracked = BTreeSet::new();
    // Submodules included, and every directory on the way to a tracked file: replacing one is not ignorable.
    for dir in [repo, view] {
        let listed = git(dir, &["ls-files", "-z", "--recurse-submodules"]).output()?;
        for file in listed.stdout.split(|&b| b == 0) {
            let file = String::from_utf8_lossy(file).into_owned();
            tracked.extend(file.match_indices('/').map(|(i, _)| file[..i].to_owned()));
            tracked.insert(file);
        }
    }
    for p in ignored {
        if !tracked.contains(&p) {
            paths.remove(&p);
        }
    }
    Ok(())
}

/// Which of `paths`, each with whether it is a directory, the ignore rules in `dir` name.
fn ignored_in(dir: &Path, paths: &[(&str, bool)]) -> Result<Vec<String>, FsError> {
    let mut input = Vec::new();
    for (p, is_dir) in paths {
        input.extend_from_slice(p.as_bytes());
        // A trailing slash lets `build/` match.
        if *is_dir {
            input.push(b'/');
        }
        input.push(0);
    }
    if input.is_empty() {
        return Ok(Vec::new());
    }
    let mut child = git(dir, &["check-ignore", "--no-index", "--stdin", "-z"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().ok_or_else(|| bad("git check-ignore: no stdin"))?;
    let writer = std::thread::spawn(move || std::io::Write::write_all(&mut stdin, &input));
    let out = child.wait_with_output()?;
    writer.join().map_err(|_| bad("git check-ignore: writer failed"))??;
    // 1: nothing is ignored.
    if !matches!(out.status.code(), Some(0 | 1)) {
        return Err(bad(format!("git check-ignore failed in {}", dir.display())));
    }
    let names = out.stdout.split(|&b| b == 0).filter(|p| !p.is_empty());
    Ok(names.map(|p| String::from_utf8_lossy(p).trim_end_matches('/').to_owned()).collect())
}

/// Ctrl-C was pressed, or the process was asked to end: no further agent is started.
static STOP: AtomicBool = AtomicBool::new(false);
/// Asked to end (`SIGTERM`, `SIGHUP`): what the agent had done so far is saved, not merged.
static ENDING: AtomicBool = AtomicBool::new(false);
/// The agent being waited for, or 0.
static AGENT: AtomicI32 = AtomicI32::new(0);

extern "C" fn note(signal: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
    if signal == libc::SIGTERM || signal == libc::SIGHUP {
        ENDING.store(true, Ordering::SeqCst);
        let agent = AGENT.load(Ordering::SeqCst);
        if agent > 0 {
            // SAFETY: `kill` is safe in a signal handler and touches no memory.
            unsafe { libc::kill(agent, signal) };
        }
    }
}

const SIGNALS: [libc::c_int; 4] = [libc::SIGINT, libc::SIGQUIT, libc::SIGTERM, libc::SIGHUP];

/// Handle `signals` with `note`, except those this process was started ignoring (a background job, `nohup`).
fn watch(signals: &[libc::c_int]) {
    for &signal in signals {
        // SAFETY: the handler only uses atomics and `kill`. Programs started from here get the default back.
        unsafe {
            if libc::signal(signal, note as *const () as libc::sighandler_t) == libc::SIG_IGN {
                libc::signal(signal, libc::SIG_IGN);
            }
        }
    }
}

/// Wait for the command. Ctrl-C goes to it too: it decides what that means, and this process stays to clean up.
/// A request to end is passed on to it.
fn wait(mut command: Command, program: &str) -> Result<std::process::ExitStatus, FsError> {
    let mut child = command.spawn().map_err(|e| bad(format!("{program}: {e}")))?;
    AGENT.store(child.id() as i32, Ordering::SeqCst);
    watch(&SIGNALS);
    let status = child.wait();
    AGENT.store(0, Ordering::SeqCst);
    Ok(status?)
}

#[cfg(target_os = "linux")]
struct View {
    store: PathBuf,
    dir: PathBuf,
    merged: PathBuf,
    /// The read-only directories under the view, topmost first.
    lower: Vec<PathBuf>,
}

#[cfg(target_os = "linux")]
impl View {
    fn new(repo: &Path, store: &Path, dir: &Path) -> Result<View, FsError> {
        let open = crate::store::NodusStore::open(crate::StoreConfig::new(store))?;
        let (layer, left_out) = crate::posix::seal_tree_counted(&open, repo)?;
        if left_out > 0 {
            say!(
                "nodusfs: warning: {left_out} entries are not in the agent's view (sockets, FIFOs, names that are not \
                 UTF-8, .nodusfs directories); they stay as they are in the repository"
            );
        }
        let lower = crate::fork::mount_snapshot(&open, store, &layer, dir)?;
        let dir = dir.canonicalize()?;
        Ok(View { store: store.to_path_buf(), merged: dir.join("merged"), dir, lower })
    }

    fn root(&self) -> &Path {
        &self.merged
    }

    fn command(
        &self,
        cmd: &[String],
        repo: &Path,
        inside: &Path,
        envs: &[(&str, std::ffi::OsString)],
        _options: &Options,
    ) -> Result<std::process::ExitStatus, FsError> {
        let c = |p: &Path| std::ffi::CString::new(p.as_os_str().as_encoded_bytes()).map_err(|_| bad("NUL in a path"));
        // Collected again so that an empty `inside` leaves no trailing slash in `PWD`.
        let here: PathBuf = repo.join(inside).components().collect();
        let (from, to, cwd) = (c(&self.merged)?, c(repo)?, c(&here)?);
        let mut command = Command::new(&cmd[0]);
        command.args(&cmd[1..]).env("PWD", &here);
        command.envs(envs.iter().map(|(k, v)| (k, v)));
        let bind = move || {
            let none = std::ptr::null();
            // SAFETY: every pointer is null or a NUL-terminated string owned by this closure. The calls are safe
            // between fork and exec.
            let failed = unsafe {
                libc::unshare(libc::CLONE_NEWNS) != 0
                    || libc::mount(none, c"/".as_ptr(), none, libc::MS_REC | libc::MS_PRIVATE, std::ptr::null()) != 0
                    || libc::mount(from.as_ptr(), to.as_ptr(), none, libc::MS_BIND, std::ptr::null()) != 0
                    || libc::chdir(cwd.as_ptr()) != 0
            };
            if failed {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        };
        // SAFETY: see above.
        unsafe { std::os::unix::process::CommandExt::pre_exec(&mut command, bind) };
        wait(command, &cmd[0])
    }

    /// Only what the upper directory names can differ, so the cost follows what the agent did.
    fn changes(&self) -> Result<BTreeSet<String>, FsError> {
        let mut out = BTreeSet::new();
        let mut stack = vec![String::new()];
        while let Some(dir) = stack.pop() {
            for name in apply::names(&self.dir.join("upper").join(&dir))? {
                let p = if dir.is_empty() { name } else { format!("{dir}/{name}") };
                let upper = self.dir.join("upper").join(&p);
                let merged_over = upper.is_dir() && !upper.is_symlink() && !crate::fork::is_opaque(&upper);
                if merged_over && self.get(&p).is_some_and(|b| b.is_dir() && !b.is_symlink()) {
                    stack.push(p);
                } else {
                    apply::compare(self, &self.merged, &p, &|_| false, &mut out)?;
                }
            }
        }
        Ok(out)
    }

    fn discard(self) -> Result<(), FsError> {
        crate::fork::discard(&self.store, std::slice::from_ref(&self.dir))
    }
}

#[cfg(target_os = "linux")]
impl Base for View {
    fn get(&self, p: &str) -> Option<PathBuf> {
        if p.is_empty() {
            return self.lower.first().cloned();
        }
        crate::fork::below(&self.lower, p).map(|(layer, _)| layer.join(p))
    }

    fn names(&self, p: &str) -> Result<BTreeSet<String>, FsError> {
        let mut out = BTreeSet::new();
        for layer in &self.lower {
            if let Some(dir) = apply::find(layer, p).filter(|d| d.is_dir() && !d.is_symlink()) {
                out.extend(apply::names(&dir)?);
            }
        }
        out.retain(|name| self.get(&if p.is_empty() { name.clone() } else { format!("{p}/{name}") }).is_some());
        Ok(out)
    }
}

/// A copy-on-write copy of a directory. One `clonefile` call clones the whole tree, far faster than file by file.
#[cfg(target_os = "macos")]
fn clone_tree(from: &Path, to: &Path) -> Result<(), FsError> {
    let c = |p: &Path| std::ffi::CString::new(p.as_os_str().as_encoded_bytes()).map_err(|_| bad("NUL in a path"));
    let (a, b) = (c(from)?, c(to)?);
    // SAFETY: both are NUL-terminated strings that outlive the call.
    // 1 is CLONE_NOFOLLOW: a symlink is cloned as itself.
    if unsafe { libc::clonefile(a.as_ptr(), b.as_ptr(), 1) } == 0 {
        return Ok(());
    }
    // Another volume, or not APFS.
    if Command::new("/bin/cp").arg("-Rp").arg(from).arg(to).status()?.success() {
        Ok(())
    } else {
        Err(bad(format!("could not copy {}", from.display())))
    }
}

/// `sandbox-exec`, set to refuse writes under `repo` and allow everything else. `ps` and `top` are setuid, which a
/// sandbox may not start: they run outside it (neither writes files), as agents and their hooks expect them.
#[cfg(target_os = "macos")]
fn read_only(repo: &Path) -> Command {
    let mut define = std::ffi::OsString::from("REPO=");
    define.push(repo);
    let mut command = Command::new("/usr/bin/sandbox-exec");
    command.arg("-D").arg(define);
    let profile = "(version 1)(allow default)(deny file-write* (subpath (param \"REPO\")))\
                   (allow process-exec (literal \"/bin/ps\") (literal \"/usr/bin/top\") (with no-sandbox))";
    command.args(["-p", profile]);
    command
}

/// A file as it was when cloned. Any later change moves the change time, which nothing can set back.
#[cfg(target_os = "macos")]
fn stamp(path: &Path) -> Option<[i64; 6]> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::symlink_metadata(path).ok()?;
    Some([m.ino() as i64, m.size() as i64, m.mtime(), m.mtime_nsec(), m.ctime(), m.ctime_nsec()])
}

#[cfg(target_os = "macos")]
struct View {
    dir: PathBuf,
    base: PathBuf,
    merged: PathBuf,
    stamps: std::collections::HashMap<String, [i64; 6]>,
}

#[cfg(target_os = "macos")]
impl View {
    fn new(repo: &Path, _store: &Path, dir: &Path) -> Result<View, FsError> {
        std::fs::create_dir_all(dir)?;
        let (base, merged) = (dir.join("base"), dir.join("merged"));
        clone_tree(repo, &merged)?;
        // The base is only ever compared with, and `.git` never is: leaving it out saves cloning it twice.
        std::fs::create_dir(&base)?;
        for entry in std::fs::read_dir(&merged)? {
            let name = entry?.file_name();
            if name != ".git" {
                clone_tree(&merged.join(&name), &base.join(&name))?;
            }
        }
        let mut stamps = std::collections::HashMap::new();
        let mut stack = vec![String::new()];
        while let Some(d) = stack.pop() {
            for entry in std::fs::read_dir(merged.join(&d))? {
                let entry = entry?;
                // A name that is not UTF-8 is warned about when the trees are compared.
                let Ok(name) = entry.file_name().into_string() else { continue };
                if d.is_empty() && name == ".git" {
                    continue;
                }
                let p = if d.is_empty() { name } else { format!("{d}/{name}") };
                // The directory listing says what each entry is: one `stat` a file is all this costs.
                let kind = entry.file_type()?;
                if kind.is_dir() {
                    stack.push(p);
                } else if let Some(s) = stamp(&entry.path()) {
                    if kind.is_symlink() && std::fs::read_link(entry.path()).is_ok_and(|to| to.starts_with(repo)) {
                        say!("nodusfs: warning: {p} links to an absolute path into the real repository, not the agent's copy");
                    }
                    stamps.insert(p, s);
                }
            }
        }
        Ok(View { dir: dir.to_path_buf(), base, merged, stamps })
    }

    fn root(&self) -> &Path {
        &self.merged
    }

    fn command(
        &self,
        cmd: &[String],
        repo: &Path,
        inside: &Path,
        envs: &[(&str, std::ffi::OsString)],
        options: &Options,
    ) -> Result<std::process::ExitStatus, FsError> {
        let cwd: PathBuf = self.merged.join(inside).components().collect();
        let mut command = if options.allow_repo_writes {
            Command::new(&cmd[0])
        } else if read_only(repo).arg("/usr/bin/true").output().is_ok_and(|o| o.status.success()) {
            let mut command = read_only(repo);
            command.arg(&cmd[0]);
            command
        } else {
            say!("nodusfs: warning: already in a sandbox, so writes to the repository by absolute path are not blocked");
            Command::new(&cmd[0])
        };
        command.args(&cmd[1..]).current_dir(&cwd).env("PWD", &cwd);
        command.envs(envs.iter().map(|(k, v)| (k, v)));
        wait(command, &cmd[0])
    }

    fn changes(&self) -> Result<BTreeSet<String>, FsError> {
        let mut out = BTreeSet::new();
        let untouched = |p: &str| self.stamps.get(p).is_some_and(|s| stamp(&self.merged.join(p)).as_ref() == Some(s));
        apply::compare(self, &self.merged, "", &untouched, &mut out)?;
        Ok(out)
    }

    /// Deleting a large tree takes seconds on APFS: move it aside and let it happen after we have returned.
    fn discard(self) -> Result<(), FsError> {
        let mut gone = self.dir.clone().into_os_string();
        gone.push(".deleting");
        std::fs::rename(&self.dir, &gone)?;
        let mut rm = Command::new("/bin/rm");
        rm.arg("-rf").arg(&gone).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
        std::os::unix::process::CommandExt::process_group(&mut rm, 0);
        rm.spawn()?;
        Ok(())
    }
}

#[cfg(target_os = "macos")]
impl Base for View {
    fn get(&self, p: &str) -> Option<PathBuf> {
        apply::find(&self.base, p)
    }

    fn names(&self, p: &str) -> Result<BTreeSet<String>, FsError> {
        apply::names(&self.base.join(p))
    }
}
