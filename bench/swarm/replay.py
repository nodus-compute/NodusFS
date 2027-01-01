#!/usr/bin/env python3
"""Replay real commits as agents working in parallel, and count how often their merge conflicts. Needs root.

Each window takes one commit of a repository as the shared starting tree, and the next commits whose diffs apply to it
on their own as the agents' tasks. Every agent applies one diff in its own fork, and the forks are joined in commit
order. This is a proxy: commits written one after another overlap less than agents that cannot see each other.

  sudo python3 bench/swarm/replay.py --bin target/release/nodusfs --out replay.md REPO...
"""
import argparse, os, re, shutil, subprocess
from pathlib import Path

AGENTS, WINDOWS = 16, 12


def run(*cmd, cwd=None, data=None, ok=(0,)):
    r = subprocess.run([str(c) for c in cmd], cwd=cwd, input=data, capture_output=True)
    if r.returncode not in ok:
        raise RuntimeError(f"{cmd}: {r.stderr.decode(errors='replace')[-2000:]}")
    return r


def read(path):
    return os.readlink(path).encode() if path.is_symlink() else path.read_bytes() if path.is_file() else None


def expect(work, tree, views, tasks):
    """What git makes of the same edits: each agent's version of a file merged in turn with `git merge-file`."""
    result = {}
    for view, (_, files) in zip(views, tasks):
        for name in files:
            rel = os.fsdecode(name)
            base, mine = read(tree / rel), read(view / rel)
            ours = result.get(rel, base)
            if ours == base or ours == mine:
                result[rel] = mine
                continue
            if mine == base:
                continue
            parts = [work / n for n in ("ours", "base", "mine")]
            for part, data in zip(parts, (ours, base, mine)):
                part.write_bytes(data or b"")
            merged = run("git", "merge-file", "-p", *parts, ok=range(256))
            result[rel] = merged.stdout if merged.returncode == 0 else None
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--out", default="replay.md")
    ap.add_argument("repos", nargs="+")
    args = ap.parse_args()
    nodus = Path(args.bin).resolve()
    wrong = []
    out = [f"# Real commits replayed as {AGENTS} parallel agents", "",
           "| repository | agents | share a file with an earlier agent | conflicts left by line merge | files line-merged |",
           "|---|---|---|---|---|"]
    for repo in map(Path, args.repos):
        def git(*a, **kw):
            return run("git", "-c", f"safe.directory={repo}", "-C", repo, *a, **kw)

        history = git("rev-list", "--first-parent", "--no-merges", "HEAD").stdout.decode().split()[::-1]
        total = overlapping = conflicts = merged = windows = 0
        start = len(history) - 1 - AGENTS * 4
        while windows < WINDOWS and start > 0:
            base, later = history[start], history[start + 1:start + AGENTS * 4 + 1]
            start -= AGENTS * 4
            work = Path(f"/mnt/replay/{repo.name}-{windows}")
            shutil.rmtree(work, ignore_errors=True)
            (work / "tree").mkdir(parents=True)
            run("tar", "-x", "-C", work / "tree", data=git("archive", base).stdout)
            tasks = []
            for commit in later:
                diff = git("diff", "--binary", "--no-renames", f"{commit}^", commit).stdout
                if diff and run("git", "apply", "--check", cwd=work / "tree", data=diff, ok=(0, 1, 128)).returncode == 0:
                    files = set(re.findall(rb"^diff --git a/(.*?) b/", diff, re.M))
                    tasks.append((diff, files))
                if len(tasks) == AGENTS:
                    break
            if len(tasks) < AGENTS:
                continue
            windows += 1
            layer = run(nodus, "seal", work / "store", work / "tree").stdout.decode().strip()
            dirs = [work / f"a{i}" for i in range(AGENTS)]
            run(nodus, "fork", "--store", work / "store", "--ns", "main", "--layer", layer, *dirs)
            for d, (diff, _) in zip(dirs, tasks):
                run("git", "apply", cwd=d / "merged", data=diff)
            wanted = expect(work, work / "tree", [d / "merged" for d in dirs], tasks)
            report = run(nodus, "join", "--store", work / "store", *dirs, ok=(0, 3)).stderr.decode()
            seen = set()
            for _, files in tasks:
                overlapping += bool(files & seen)
                seen |= files
            total += AGENTS
            conflicts += report.count("nodusfs: conflict")
            merged += int(re.search(r"(\d+) files line-merged", report)[1])
            left = [d for d in dirs if d.exists()]
            if left:
                run(nodus, "drop", "--store", work / "store", *left)
            if "nodusfs: conflict" not in report:
                run(nodus, "fork", "--store", work / "store", "--ns", "main", work / "after")
                wrong += [f"{repo.name} {base[:8]} {rel}" for rel, data in wanted.items()
                          if read(work / "after" / "merged" / rel) != data]
                run(nodus, "drop", "--store", work / "store", work / "after")
            shutil.rmtree(work)
        percent = lambda n: f"{n} ({100 * n / max(total, 1):.0f}%)"
        out.append(f"| {repo.name} | {total} in {windows} windows | {percent(overlapping)} | {percent(conflicts)} "
                   f"| {merged} |")
        print(out[-1], flush=True)
    out += ["", f"Merged files that differ from git's result: {len(wrong)}"] + [f"- {w}" for w in wrong]
    Path(args.out).write_text("\n".join(out) + "\n")
    print(out[-1 - len(wrong):])
    if wrong:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
