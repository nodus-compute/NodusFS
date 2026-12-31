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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--out", default="replay.md")
    ap.add_argument("repos", nargs="+")
    args = ap.parse_args()
    nodus = Path(args.bin).resolve()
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
            shutil.rmtree(work)
        percent = lambda n: f"{n} ({100 * n / max(total, 1):.0f}%)"
        out.append(f"| {repo.name} | {total} in {windows} windows | {percent(overlapping)} | {percent(conflicts)} "
                   f"| {merged} |")
        print(out[-1], flush=True)
    Path(args.out).write_text("\n".join(out) + "\n")


if __name__ == "__main__":
    main()
