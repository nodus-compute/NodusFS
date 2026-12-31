# Contributing to NodusFS

Issues and pull requests are welcome.

## The rule

**Every pull request answers four questions, under these four headings.**
A pull request missing any of them is not reviewed.

| # | Heading | Write | Not enough |
|---|---|---|---|
| 1 | **What changed** | The files and behavior that are different now. | "Various fixes" |
| 2 | **Why** | The problem, bug or measurement that required it. Link the issue. | "Cleanup", "Improvement" |
| 3 | **Result** | What happens now compared with before. Include anything that got worse. | "Works", "Faster" |
| 4 | **Proof** | Command, output, and commit SHA that show the result. | "Tested locally" |

### Example

> **What changed:** `src/store.rs` appends now store only the new bytes' chunks.
>
> **Why:** Each append re-read and rewrote the whole file, so cost grew with file size.
>
> **Result:** Appends to one growing file went from about 1,000 to 70,000 ops/s. Nothing else moved.
>
> **Proof:** a green CI run and `make bench` before and after, at commit `<sha>`.

(The numbers are illustrative.)

## What counts as proof

| Change | Required proof |
|---|---|
| Any code | A green CI run at the PR's head commit (link it) |
| Bug fix | Also the command and output that reproduce it before the fix, and the same run after |
| Performance | Also before and after numbers, following the benchmark rules below |
| Docs only | A link to the rendered page, and the source of every number |

CI runs `make verify`, the mount clippy and the proofs for you. For anything CI
does not cover, paste the output itself. If you pushed again, the proof must be
from the new commit.

## Benchmark rules

1. Run on a quiet machine, one campaign at a time.
2. Compare baseline and change in the same window, alternating runs.
3. State the device, the ambient load, and the number of runs.
4. Label every number: **measured**, **replayed**, **published**, **estimated** or **arithmetic**.
5. Report losses. If a baseline beats us, the table says so.
6. Attach the result JSON. Never edit it by hand.
7. Spend nothing on paid APIs.

## Code rules

1. One change per pull request.
2. Do not change the `AgentFs` or `AgentView` traits; the v0 interface is frozen.
3. Keep the durability order: segment data is synced before a manifest is published.
4. Do not add code derived from another filesystem. NodusFS is original code under Apache-2.0.
5. A new dependency needs its reason under **Why**.

## Steps

```sh
git clone https://github.com/nodus-compute/NodusFS
cd NodusFS
make hooks               # optional: run make verify before each push
git checkout -b my-change
# make the change
git push -u origin my-change
```

Open the pull request and fill in the template. It is merged only with CI green.

## Reporting a bug

Say what you ran, what you expected, what happened, and give your OS, hardware
and commit SHA.
