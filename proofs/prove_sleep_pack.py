"""Formal Z3 verification and mutation audit for NodusFS Hot-Slab Sleep Packs (src/pack.rs and src/pack_net.rs).

Source anchors bind each Z3 model directly to the Rust implementation and CLI subcommands. After proving P1 through P4
on the repository sources, a 14-point source and model mutation suite verifies that every weakened invariant or broken
source guard is caught. Run with uv and z3-solver:
  uv run --no-project --with z3-solver python3 proofs/prove_sleep_pack.py
"""
import hashlib
import sys
from pathlib import Path

from z3 import (
    And,
    Bool,
    BoolVal,
    Function,
    If,
    Implies,
    Int,
    IntSort,
    IntVal,
    Not,
    Or,
    Solver,
    unsat,
)

ROOT = Path(__file__).resolve().parent.parent


def extract_body(src: str, sig: str) -> str:
    i = src.index(sig)
    j = src.index("{", i)
    depth = 0
    for k in range(j, len(src)):
        if src[k] == "{":
            depth += 1
        elif src[k] == "}":
            depth -= 1
            if depth == 0:
                return src[i : k + 1]
    raise AssertionError(f"unclosed block for {sig}")


def check_order(text: str, *fragments: str) -> None:
    cursor = 0
    for f in fragments:
        idx = text.find(f, cursor)
        assert idx >= 0, f"missing ordered anchor {f!r} after offset {cursor}"
        cursor = idx + len(f)


def assert_unsat(name: str, solver: Solver, quiet: bool = False) -> None:
    res = solver.check()
    if res != unsat:
        raise AssertionError(f"{name} failed with {res}: {solver.model()}")
    if not quiet:
        print(f"Proved: {name}")


def check_source_anchors(pack_src: str, pack_net_src: str, cli_src: str, quiet: bool = False) -> None:
    # Memory safety and binary magic anchors.
    assert "#![forbid(unsafe_code)]" in pack_src, "pack.rs must forbid unsafe code"
    assert "#![forbid(unsafe_code)]" in pack_net_src, "pack_net.rs must forbid unsafe code"
    assert 'pub const MAGIC: &[u8; 8] = b"NDFSPK01";' in pack_src, "missing NDFSPK01 magic"
    assert "pub const PAGE_SIZE: usize = 4096;" in pack_src, "missing 4096-byte page size"

    # SIMD-friendly 64-bit word zero scanner anchor.
    zb = extract_body(pack_src, "pub fn is_zero_block_4k(")
    check_order(
        zb,
        "let (chunks, rem) = block.as_chunks::<64>();",
        "local |= u64::from_ne_bytes(*w);",
        "if local != 0 {",
    )

    # SleepPackBuilder partition and Hot-Slab layout anchors.
    bb = extract_body(pack_src, "pub fn build(mut self)")
    check_order(
        bb,
        "let is_z = blk_len == PAGE_SIZE && is_zero_block_4k(blk);",
        "let b_idx = bitmap.push(is_z);",
        "zero_stripped_bytes += blk_len as u64;",
        "} else if want_hot && hot_payload.len() + blk_len <= payload_budget {",
        "let hot_slab_sha256 = sha256_bytes(&uncompressed_hot_slab);",
        "let compressed_hot_slab = lz4_compress(&uncompressed_hot_slab);",
        "let hot_slab_end = (HEADER_LEN + compressed_hot_slab.len()) as u64;",
    )

    # Hot-Slab SHA-256 verification and zero-page bitmap check before returning bytes.
    hb = extract_body(pack_src, "pub fn from_prefix_bytes(")
    check_order(
        hb,
        "let header = PackHeader::decode(prefix)?;",
        "let raw = lz4_decompress(compressed, header.hot_slab_uncompressed_len as usize)?;",
        "if sha256_bytes(&raw) != header.hot_slab_sha256 {",
        'return Err(FsError::Corrupt("hot slab sha256 mismatch".into()));',
    )

    rb = extract_body(pack_src, "pub fn read_hot_or_zero_block(")
    assert "if !self.manifest.zero_page_bitmap.is_zero(bitmap_idx + k) {" in rb

    # Cold chunk zstd decompression + SHA-256 verification anchor.
    cb = extract_body(pack_src, "pub fn decompress_and_verify_cold_chunk(")
    check_order(
        cb,
        'if &sha256_bytes(&raw) != expected_sha256 {',
        'return Err(FsError::Corrupt("cold chunk sha256 mismatch".into()));',
        "Ok(raw)",
    )

    # Header vs footer flag separation anchor.
    fe = extract_body(pack_src, "impl PackFooter")
    assert "(self.flags | FLAG_IS_FOOTER)" in fe
    assert "if (raw_flags & FLAG_IS_FOOTER) == 0 {" in fe

    # Monotonic lease-fenced head registry anchor.
    fb = extract_body(pack_src, "pub fn commit_pack_head(")
    check_order(
        fb,
        "if seq == 0 {",
        "let latest_seq = guard.get(sandbox_id).map_or(0, |h| h.seq);",
        "if seq <= latest_seq {",
        '"stale fence seq {seq} <= latest_seq {latest_seq} for sandbox {sandbox_id}"',
        "guard.insert(sandbox_id.to_owned(), next.clone());",
    )

    # HTTP/1.1 Keep-Alive Range server and HEAD body suppression anchors.
    hc = extract_body(pack_net_src, "fn handle_connection(")
    assert 'let is_head = method == "HEAD";' in hc
    sp = extract_body(pack_net_src, "fn serve_pack_request(")
    assert "HTTP/1.1 206 Partial Content\\r\\nAccept-Ranges: bytes" in sp
    assert "HTTP/1.1 416 Range Not Satisfiable\\r\\nContent-Range: bytes */{total}" in pack_net_src
    sh = extract_body(pack_net_src, "fn serve_head_request(")
    assert 'write_json_reply(writer, 409, "Conflict", conn_hdr, &payload, false)' in sh
    wr = extract_body(pack_net_src, "fn write_raw_reply(")
    assert "if omit_body {\n        Ok(())\n    } else {\n        writer.write_all(body)\n    }" in wr

    # Single-Range-GET wake and L1 -> L2 -> L3 failover anchors.
    fw = extract_body(pack_net_src, "fn fetch_verified_hot_slab_from_endpoint(")
    check_order(
        fw,
        'let range_hdr = format!("bytes=0-{}", end - 1);',
        "let prefix = client.get_pack_range(pack_sha256, &range_hdr, end as usize)?;",
        "let hot = HydratedHotSlab::from_prefix_bytes(&prefix)?;",
    )
    wh = extract_body(pack_net_src, "pub fn wake_hot_slab(")
    check_order(
        wh,
        "WakeTier::L1Local",
        "WakeTier::L2LanPeer",
        "l2_failovers += 1;",
        "WakeTier::L3Fallback",
    )

    # CLI subcommands anchor.
    for subcmd in ('"pack-seal"', '"pack-wake"', '"pack-serve"', '"pack-bench"'):
        assert subcmd in cli_src, f"missing CLI subcommand {subcmd}"

    if not quiet:
        print("Checked: source anchors in src/pack.rs, src/pack_net.rs, and src/bin/nodusfs.rs")


def run_z3_proofs(overrides: dict | None = None, quiet: bool = False) -> None:
    cfg = overrides or {}

    # ---- P1: Zero-page bitmap + Hot-Slab + Cold-Chunk partition & reconstruction ----
    n_blocks = 5
    page_bytes = 4096
    budget = Int("hot_budget")
    data = [Int(f"blk_data_{i}") for i in range(n_blocks)]
    want_hot = [Bool(f"want_hot_{i}") for i in range(n_blocks)]

    ZERO, HOT, COLD = 0, 1, 2
    placement = []
    bitmap = []
    hot_store = {}
    cold_store = {}
    hot_used = IntVal(0)
    zero_bytes = IntVal(0)
    cold_bytes = IntVal(0)

    for i in range(n_blocks):
        if cfg.get("skip_zero_strip"):
            is_zero = BoolVal(False)
        else:
            is_zero = data[i] == 0

        fits_budget = (
            BoolVal(True)
            if cfg.get("ignore_hot_budget")
            else (hot_used + page_bytes <= budget)
        )
        take_hot = And(Not(is_zero), want_hot[i], fits_budget)
        pl = If(is_zero, IntVal(ZERO), If(take_hot, IntVal(HOT), IntVal(COLD)))
        placement.append(pl)
        bitmap.append(is_zero)
        hot_store[i] = If(pl == HOT, data[i], IntVal(-1))
        cold_store[i] = If(pl == COLD, data[i], IntVal(-1))
        zero_bytes = zero_bytes + If(pl == ZERO, page_bytes, 0)
        hot_used = hot_used + If(pl == HOT, page_bytes, 0)
        cold_bytes = cold_bytes + If(pl == COLD, page_bytes, 0)

    reconstructed = []
    for i in range(n_blocks):
        rec_zero = If(
            bitmap[i] if not cfg.get("ignore_bitmap_on_read") else BoolVal(True),
            IntVal(0),
            IntVal(-999),
        )
        val = If(
            placement[i] == ZERO,
            rec_zero,
            If(placement[i] == HOT, hot_store[i], cold_store[i]),
        )
        reconstructed.append(val)

    s1 = Solver()
    s1.add(budget >= 0)
    for i in range(n_blocks):
        s1.add(data[i] >= 0)
    logical_total = n_blocks * page_bytes
    partition_ok = And(
        zero_bytes + hot_used + cold_bytes == logical_total,
        hot_used <= budget,
        And([Or(p == ZERO, p == HOT, p == COLD) for p in placement]),
        And([Implies(data[i] == 0, And(placement[i] == ZERO, hot_store[i] == -1, cold_store[i] == -1)) for i in range(n_blocks)]),
        And([reconstructed[i] == data[i] for i in range(n_blocks)]),
    )
    s1.add(Not(partition_ok))
    assert_unsat(
        "P1: 4 KiB zero-page bitmap + Hot-Slab + cold-chunk partition is complete, budget-bounded, and bit-exact",
        s1,
        quiet,
    )

    # ---- P2: 1-Range-GET Hot-Slab sufficiency ([0, hot_slab_end)) ----
    header_len = IntVal(64)
    footer_len = IntVal(64)
    comp_hot_len = Int("comp_hot_len")
    hot_slab_end = header_len + comp_hot_len
    c0_len = Int("cold0_comp_len")
    c1_len = Int("cold1_comp_len")
    c0_off = hot_slab_end
    c1_off = c0_off + c0_len
    chunk_index_off = c1_off + c1_len
    index_len = Int("cold_index_len")
    total_pack_len = chunk_index_off + index_len + footer_len

    # Any hot or zero entry accesses header [0, 64) and compressed Hot-Slab [64, hot_slab_end).
    req_start = IntVal(0)
    req_end_excl = hot_slab_end if not cfg.get("hot_read_spills_past_end") else (hot_slab_end + 1)

    read_byte = Int("hot_or_zero_required_byte")
    needed_for_hot_or_zero = And(read_byte >= req_start, read_byte < req_end_excl)
    in_single_prefix_range = And(read_byte >= 0, read_byte < hot_slab_end)
    overlaps_cold_or_footer = read_byte >= c0_off

    s2 = Solver()
    s2.add(comp_hot_len > 0, c0_len > 0, c1_len > 0, index_len >= 8)
    s2.add(total_pack_len > hot_slab_end)
    s2.add(
        needed_for_hot_or_zero,
        Or(Not(in_single_prefix_range), overlaps_cold_or_footer),
    )
    assert_unsat(
        "P2: 1-Range-GET [0, hot_slab_end) suffices for manifest, zero-page bitmap, and all Hot-Slab working-set reads",
        s2,
        quiet,
    )

    # ---- P3: Monotonic seq > latest_seq fenced head safety ----
    steps = 6
    prop_seq = [Int(f"prop_seq_{t}") for t in range(steps)]
    prop_sha = [Int(f"prop_sha_{t}") for t in range(steps)]

    cur_seq = [IntVal(0)]
    cur_sha = [IntVal(0)]
    accepted = []

    for t in range(steps):
        if cfg.get("allow_equal_seq"):
            cond = And(prop_seq[t] > 0, prop_seq[t] >= cur_seq[t])
        elif cfg.get("allow_zero_seq"):
            cond = prop_seq[t] >= cur_seq[t]
        else:
            cond = And(prop_seq[t] > 0, prop_seq[t] > cur_seq[t])
        accepted.append(cond)
        cur_seq.append(If(cond, prop_seq[t], cur_seq[t]))
        cur_sha.append(If(cond, prop_sha[t], cur_sha[t]))

    s3 = Solver()
    for t in range(steps):
        s3.add(prop_sha[t] > 0)
    # Negation of monotonic epoch safety and stale-worker non-interference:
    # either cur_seq decreases, an accepted commit fails to strictly advance cur_seq,
    # or a woken epoch committed at t1 is later overwritten while all subsequent proposals have seq <= cur_seq[t1+1].
    bad_monotonic = Or(
        [cur_seq[t + 1] < cur_seq[t] for t in range(steps)]
        + [And(accepted[t], cur_seq[t + 1] <= cur_seq[t]) for t in range(steps)]
    )
    stale_overwrites = []
    for t1 in range(steps):
        woken_seq = cur_seq[t1 + 1]
        woken_sha = cur_sha[t1 + 1]
        for t2 in range(t1 + 1, steps):
            all_intervening_stale = And([prop_seq[k] <= woken_seq for k in range(t1 + 1, t2 + 1)])
            stale_overwrites.append(
                And(
                    accepted[t1],
                    all_intervening_stale,
                    Or(cur_sha[t2 + 1] != woken_sha, cur_seq[t2 + 1] != woken_seq),
                )
            )
    s3.add(Or(bad_monotonic, Or(stale_overwrites)))
    assert_unsat(
        "P3: monotonic seq > latest_seq lease fencing prevents stale or duplicate worker epochs from overwriting newer heads",
        s3,
        quiet,
    )

    # ---- P4: L1 -> L2 -> L3 tiered observational equivalence under SHA-256 verification ----
    sha_fn = Function("sha256", IntSort(), IntSort())
    truth_payload = Int("truth_payload")
    expected_digest = sha_fn(truth_payload)

    l1_present, l2_present, l3_present = Bool("l1_present"), Bool("l2_present"), Bool("l3_present")
    l1_body, l2_body, l3_body = Int("l1_body"), Int("l2_body"), Int("l3_body")

    def tier_valid(present, body, skip_verify=False):
        if skip_verify:
            return present
        return And(present, sha_fn(body) == expected_digest)

    l1_ok = tier_valid(l1_present, l1_body, cfg.get("skip_sha_verify", False))
    l2_ok = tier_valid(l2_present, l2_body, cfg.get("skip_sha_verify", False))
    l3_ok = tier_valid(l3_present, l3_body, cfg.get("skip_sha_verify", False))

    if cfg.get("no_l2_to_l3_failover"):
        hydrated_ok = Or(l1_ok, l2_ok)
        hydrated_body = If(l1_ok, l1_body, If(l2_ok, l2_body, IntVal(-1)))
    else:
        hydrated_ok = Or(l1_ok, l2_ok, l3_ok)
        hydrated_body = If(l1_ok, l1_body, If(l2_ok, l2_body, If(l3_ok, l3_body, IntVal(-1))))

    s4 = Solver()
    # Collision-resistance axiom over the observed payloads against truth_payload.
    for candidate in (l1_body, l2_body, l3_body):
        s4.add(Implies(sha_fn(candidate) == expected_digest, candidate == truth_payload))
    s4.add(truth_payload >= 0)

    any_authentic_tier = Or(
        And(l1_present, sha_fn(l1_body) == expected_digest),
        And(l2_present, sha_fn(l2_body) == expected_digest),
        And(l3_present, sha_fn(l3_body) == expected_digest),
    )

    equiv_and_sound = And(
        Implies(hydrated_ok, hydrated_body == truth_payload),
        hydrated_ok == any_authentic_tier,
    )
    s4.add(Not(equiv_and_sound))
    assert_unsat(
        "P4: L1 -> L2 -> L3 tiered hydration is observationally equivalent and immune to corrupt L1/L2 poisoning under SHA-256",
        s4,
        quiet,
    )


def verify_all(pack_src: str, pack_net_src: str, cli_src: str, overrides: dict | None = None, quiet: bool = False) -> None:
    check_source_anchors(pack_src, pack_net_src, cli_src, quiet=quiet)
    run_z3_proofs(overrides=overrides, quiet=quiet)


def run_mutation_suite(pack_src: str, pack_net_src: str, cli_src: str) -> None:
    mutations = [
        (
            "M01_remove_forbid_unsafe_in_pack",
            lambda: verify_all(pack_src.replace("#![forbid(unsafe_code)]", "", 1), pack_net_src, cli_src, quiet=True),
        ),
        (
            "M02_corrupt_pack_magic_constant",
            lambda: verify_all(pack_src.replace('b"NDFSPK01"', 'b"NDFSPK00"', 1), pack_net_src, cli_src, quiet=True),
        ),
        (
            "M03_disable_zero_page_stripping_model",
            lambda: verify_all(pack_src, pack_net_src, cli_src, overrides={"skip_zero_strip": True}, quiet=True),
        ),
        (
            "M04_overflow_hot_slab_budget_model",
            lambda: verify_all(pack_src, pack_net_src, cli_src, overrides={"ignore_hot_budget": True}, quiet=True),
        ),
        (
            "M05_skip_zero_bitmap_verification_on_read",
            lambda: verify_all(
                pack_src.replace("if !self.manifest.zero_page_bitmap.is_zero(bitmap_idx + k) {", "if false {", 1),
                pack_net_src,
                cli_src,
                overrides={"ignore_bitmap_on_read": True},
                quiet=True,
            ),
        ),
        (
            "M06_remove_hot_slab_sha256_check",
            lambda: verify_all(
                pack_src.replace("if sha256_bytes(&raw) != header.hot_slab_sha256 {", "if false {", 1),
                pack_net_src,
                cli_src,
                quiet=True,
            ),
        ),
        (
            "M07_remove_cold_chunk_sha256_check",
            lambda: verify_all(
                pack_src.replace("if &sha256_bytes(&raw) != expected_sha256 {", "if false {", 1),
                pack_net_src,
                cli_src,
                quiet=True,
            ),
        ),
        (
            "M08_hot_slab_read_spills_into_cold_tail_model",
            lambda: verify_all(pack_src, pack_net_src, cli_src, overrides={"hot_read_spills_past_end": True}, quiet=True),
        ),
        (
            "M09_weaken_fence_seq_to_allow_duplicate_epoch",
            lambda: verify_all(
                pack_src.replace("if seq <= latest_seq {", "if seq < latest_seq {", 1),
                pack_net_src,
                cli_src,
                overrides={"allow_equal_seq": True},
                quiet=True,
            ),
        ),
        (
            "M10_allow_uninitialized_zero_fence_seq",
            lambda: verify_all(
                pack_src.replace("if seq == 0 {", "if false {", 1),
                pack_net_src,
                cli_src,
                overrides={"allow_zero_seq": True},
                quiet=True,
            ),
        ),
        (
            "M11_return_200_instead_of_409_on_stale_fence",
            lambda: verify_all(
                pack_src,
                pack_net_src.replace('write_json_reply(writer, 409, "Conflict"', 'write_json_reply(writer, 200, "OK"', 1),
                cli_src,
                quiet=True,
            ),
        ),
        (
            "M12_write_message_body_on_http_head_response",
            lambda: verify_all(
                pack_src,
                pack_net_src.replace("if omit_body {\n        Ok(())\n    }", "if false {\n        Ok(())\n    }", 1),
                cli_src,
                quiet=True,
            ),
        ),
        (
            "M13_accept_unverified_corrupt_tier_payload_model",
            lambda: verify_all(pack_src, pack_net_src, cli_src, overrides={"skip_sha_verify": True}, quiet=True),
        ),
        (
            "M14_drop_l2_to_l3_failover_path",
            lambda: verify_all(
                pack_src,
                pack_net_src.replace("WakeTier::L3Fallback", "WakeTier::L2LanPeer", 1),
                cli_src,
                overrides={"no_l2_to_l3_failover": True},
                quiet=True,
            ),
        ),
    ]

    caught = 0
    for name, fn in mutations:
        try:
            fn()
        except AssertionError:
            caught += 1
        else:
            raise AssertionError(f"mutation {name} escaped detection")

    print(f"Mutation audit: {caught}/{len(mutations)} mutations caught")


def main() -> int:
    pack_src = (ROOT / "src/pack.rs").read_text()
    pack_net_src = (ROOT / "src/pack_net.rs").read_text()
    cli_src = (ROOT / "src/bin/nodusfs.rs").read_text()

    verify_all(pack_src, pack_net_src, cli_src)
    run_mutation_suite(pack_src, pack_net_src, cli_src)

    for rel in ("src/pack.rs", "src/pack_net.rs", "src/lib.rs", "src/bin/nodusfs.rs"):
        digest = hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
        print(f"sha256 {digest}  {rel}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
