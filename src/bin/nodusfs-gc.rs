// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! `nodusfs-gc`: content-addressed garbage collection for a NodusFS store.
//!
//! usage: nodusfs-gc --root <dir> [--reap] [--json]
//!
//! Default mode is report-only: an inventory of zero-reference chunks
//! (counts and bytes) with nothing reaped. `--reap` runs the checkpointed
//! destructive pass (journal-audited; the design is stated in
//! docs/nodusfs.md, the gc section).

use nodusfs::gc_floating::{GcMode, GcReport};
use nodusfs::store::NodusStore;
use nodusfs::StoreConfig;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut root: Option<String> = None;
    let mut reap = false;
    let mut json = false;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--root" => {
                i += 1;
                root = args.get(i).cloned();
            }
            "--reap" => reap = true,
            "--json" => json = true,
            other => {
                eprintln!("unknown arg {other}");
                std::process::exit(2);
            }
        }
        i += 1;
    }
    let Some(root) = root else {
        eprintln!("usage: nodusfs-gc --root <dir> [--reap] [--json]");
        std::process::exit(2);
    };
    let store = match NodusStore::open(StoreConfig::new(root.as_str())) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("open store at {root}: {e}");
            std::process::exit(1);
        }
    };
    let mode = if reap { GcMode::Reap } else { GcMode::Report };
    match store.gc(mode) {
        Ok(rep) => {
            if json {
                println!("{}", serde_json::to_string_pretty(&rep).unwrap());
            } else {
                print_report(&rep);
            }
            if rep.aborted {
                std::process::exit(1);
            }
        }
        Err(e) => {
            eprintln!("gc: {e}");
            std::process::exit(1);
        }
    }
}

fn print_report(rep: &GcReport) {
    println!("nodusfs-gc {}  epoch {}  elapsed {} ms", rep.mode, rep.epoch, rep.elapsed_ms);
    println!("  scanned chunks   {}", rep.scanned_chunks);
    println!(
        "  live chunks      {}  (layer manifests, live session overlays, replay-needed journal records)",
        rep.live_chunks
    );
    println!(
        "  candidates       {}  zero-reference, {} stored bytes / {} logical bytes",
        rep.candidates.len(),
        fmt_bytes(rep.candidate_stored_bytes),
        fmt_bytes(rep.candidate_logical_bytes)
    );
    if rep.mode == "reap" {
        println!(
            "  reaped           {}  chunks, {} stored bytes reclaimed / {} logical",
            rep.reaped.len(),
            fmt_bytes(rep.reaped.iter().map(|c| c.stored_bytes).sum()),
            fmt_bytes(rep.reaped.iter().map(|c| c.logical_bytes).sum())
        );
        println!(
            "  canceled         {}  (a concurrent commit referenced them; never reaped)",
            rep.canceled
        );
        println!("  journal audited  {}", rep.journal_audited);
    }
    if rep.marker_stale_detected {
        println!("  marker stale     detected (recomputed from durable state)");
    }
    if rep.aborted {
        println!("  ABORTED          the run's marker failed journal confirmation; nothing was touched");
    } else if rep.mode == "report" {
        println!("  report-only      nothing reaped; run with --reap to reclaim");
    }
}

fn fmt_bytes(n: u64) -> String {
    if n >= 1_000_000 {
        format!("{:.1} MiB", n as f64 / (1024.0 * 1024.0))
    } else if n >= 1_000 {
        format!("{:.1} KiB", n as f64 / 1024.0)
    } else {
        format!("{n} B")
    }
}
