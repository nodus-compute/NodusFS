#!/usr/bin/env python3
"""Many generations of one swarm: join time per generation, including NodusFS's periodic publish. Needs root.

  sudo python3 bench/swarm/generations.py --bin target/release/nodusfs --out generations.md
"""
import argparse, random, statistics
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import bench

GENERATIONS, AGENTS = 30, 16


def work(view, agent, gen):
    rng = random.Random(agent)
    for i in rng.sample(range(bench.FILES // 2, bench.FILES), bench.READS):
        (view / bench.rel(i)).read_bytes()
    for i in range(agent * bench.EDITS, (agent + 1) * bench.EDITS):
        (view / bench.rel(i)).write_text(f"agent {agent} generation {gen}\n" * 50)
    for j in range(bench.ADDS):
        (view / f"d{(agent + j) % bench.DIRS:03}/new-{gen}-{agent}-{j}.txt").write_text(f"{gen}\n")
    if gen:
        (view / f"d{agent % bench.DIRS:03}/new-{gen - 1}-{agent}-0.txt").unlink()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--out", default="generations.md")
    args = ap.parse_args()
    bench.Nodus.binary = str(Path(args.bin).resolve())
    bench.setup([])
    out = [f"# {GENERATIONS} generations of {AGENTS} agents", "",
           "| files | backend | median join | slowest join | all joins | all forks |", "|---|---|---|---|---|---|"]
    for files in (4000, 40000):
        bench.FILES = files
        src = bench.ROOT / "ext4" / f"src{files}"
        bench.make_tree(src)
        for cls in (bench.Nodus, bench.OverlayTuned):
            b = cls(src)
            forks, joins = [], []
            for gen in range(GENERATIONS):
                forks.append(bench.timed(b.fork, AGENTS))
                dirs = b.agents(AGENTS)
                bench.cold()
                with ThreadPoolExecutor(AGENTS) as pool:
                    list(pool.map(lambda i: work(b.view(dirs[i]), i, gen), range(AGENTS)))
                joins.append(bench.timed(b.join, dirs))
                b.drop([d for d in dirs if d.exists()])
            # The last generation must be visible to the next.
            b.fork(1)
            view = b.view(b.agents(1)[0])
            assert (view / bench.rel(0)).read_text().startswith(f"agent 0 generation {GENERATIONS - 1}")
            assert not (view / f"d000/new-{GENERATIONS - 2}-0-0.txt").exists()
            b.drop(b.agents(1))
            out.append(f"| {files} | {b.name} | {statistics.median(joins):.3f} | {max(joins):.3f} "
                       f"| {sum(joins):.2f} | {sum(forks):.2f} |")
            print(out[-1], flush=True)
    Path(args.out).write_text("\n".join(out) + "\n")


if __name__ == "__main__":
    main()
