"""Bounded exhaustive check of the seal's stat cache (`StatCache`, src/posix.rs) at this revision.

Model: one file with contents, a change time in whole seconds (coarser than the real one, so worse) and, for a memory
mapping, whether its page is dirty. A seal is the steps the code takes, and every writer event may fall between any
two of them:

  stat -> (eligible and not cached) write back -> stat again -> read -> record (only if the last stat was eligible)

  eligible: ctime < seal start - 1

Writer events: write() (moves ctime, changes contents), a store through a mapping (moves ctime only when the page is
clean, because only then does it fault), kernel writeback (cleans the page), the clock moving on.

  S  in every reachable state, a cache entry whose change time matches the file holds the file's contents

Also checked: each guard is needed (without the write back, or without the one-second margin, S fails), and S fails
if a write() can stay between its timestamp and its data across a whole seal. The last is an assumption of the code:
no write() or pinned-page I/O is in flight while sealing. A host that seals only with its writers stopped has it.

Run: python3 proofs/prove_stat_cache.py
"""
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "src/posix.rs").read_text()
END = 5  # seconds the clock can reach


def check(write_back=True, margin=1, in_flight=False):
    """Breadth over every interleaving. A state is (now, ctime, data, dirty, pending, entry, seal)."""
    start = (0, 0, 0, False, False, None, None)
    seen, todo = {start}, [start]
    while todo:
        now, ctime, data, dirty, pending, entry, seal = state = todo.pop()
        if entry is not None and entry[0] == ctime and entry[1] != data and not pending:
            return state
        next_states = []
        new = data + 1
        if data < 3:
            next_states.append((now, now, new, dirty, pending, entry, seal))  # write()
            next_states.append((now, ctime if dirty else now, new, True, pending, entry, seal))  # mapped store
            if in_flight and not pending:
                next_states.append((now, now, data, dirty, True, entry, seal))  # write() moves the time ...
        if pending and data < 4:
            next_states.append((now, ctime, new, dirty, False, entry, seal))  # ... and later its data lands
        if dirty:
            next_states.append((now, ctime, data, False, pending, entry, seal))  # kernel writeback
        if now < END:
            next_states.append((now + 1, ctime, data, dirty, pending, entry, seal))
        # The seal: (step, start, stamp, record, contents read)
        if seal is None:
            next_states.append((now, ctime, data, dirty, pending, entry, ("stat", now, None, False, None)))
        else:
            step, began, stamp, record, read = seal
            eligible = ctime < began - margin
            if step == "stat":
                if eligible and entry is not None and entry[0] == ctime:
                    next_states.append((now, ctime, data, dirty, pending, entry, None))  # hit: S covers it
                else:
                    after = "write_back" if eligible and write_back else "read"
                    next_states.append((now, ctime, data, dirty, pending, entry,
                                        (after, began, ctime, eligible, None)))
            elif step == "write_back":
                next_states.append((now, ctime, data, False, pending, entry, ("restat", began, stamp, record, None)))
            elif step == "restat":
                next_states.append((now, ctime, data, dirty, pending, entry, ("read", began, ctime, eligible, None)))
            elif step == "read":
                next_states.append((now, ctime, data, dirty, pending, entry, ("record", began, stamp, record, data)))
            else:
                next_states.append((now, ctime, data, dirty, pending, (stamp, read) if record else None, None))
        for s in next_states:
            if s not in seen:
                seen.add(s)
                todo.append(s)
    return None


def order(*fragments):
    positions = [SRC.index(f) for f in fragments]
    assert positions == sorted(positions), fragments


assert check() is None, check()
assert check(write_back=False) is not None, "the model does not need the write back"
assert check(margin=-END) is not None, "the model does not need the margin"
assert check(in_flight=True) is not None, "the model misses a write in flight"

# The source does what the model does, in that order.
assert "m.is_file() && m.dev() == self.dev && m.ctime() < self.started - 1" in SRC
assert "[m.len() as i64, m.mtime(), m.mtime_nsec(), m.ctime(), m.ctime_nsec()]" in SRC
assert "libc::SYNC_FILE_RANGE_WAIT_BEFORE | libc::SYNC_FILE_RANGE_WRITE | libc::SYNC_FILE_RANGE_WAIT_AFTER" in SRC
assert "0xEF53 | 0x5846_5342 | 0x9123_683E" in SRC
order("let started = std::time::SystemTime::now()",
      "let mut meta = std::fs::symlink_metadata(path)",
      ".filter(|s| s.stamp == stamp(&meta) && s.chunks.iter().all(|a| store.has_chunk(a)));",
      "if StatCache::write_back(path).is_ok() {",
      "record = c.records(&meta);",
      "Some(std::fs::read(path)",
      "if record {",
      "let layer = store.seal_entries(entries, true)?;",
      "c.save(&seen);")
print("Checked: a cache entry that matches a file's change time holds its contents, for every interleaving in bounds")
print("Checked: the write back and the one-second margin are each needed")
print("Assumed: no write() or pinned-page I/O is in flight while sealing (the model fails without it)")
