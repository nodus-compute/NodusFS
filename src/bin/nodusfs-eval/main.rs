// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! nodusfs-eval: the full publishable benchmark + evaluation suite
//! (docs/eval.md). One command runs the correctness and durability evals,
//! then the workload battery as alternating same-window A/B pairs against
//! every registered baseline, and writes a schema-versioned results JSON
//! plus a generated Markdown report the generator refuses to emit unless
//! every advertised workload and every registered baseline cell is
//! accounted for.
//!
//!   make eval          full campaign (the publishable run)
//!   make eval-smoke    short pipeline smoke, labeled smoke, never published
//!   nodusfs-eval --report-only bench/results/eval.json
//!                      re-render the report from a results JSON, no measuring

use checks::run_all;
use fixture::{
    ambient_snapshot, build_big_tree, build_transcript_tree, epoch_ms, git_commit_sha, host_specs,
    iso_now, new_work_root, rm_rf, rustc_version, RunKind, Scale,
};
use registry::{Backend, DirBaseline, NodusDriver, SuiteCtx};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;

mod checks;
mod crash;
mod fixture;
mod registry;
mod report;
mod workloads;

struct Args {
    kind: RunKind,
    out: PathBuf,
    report_out: PathBuf,
    pairs_override: Option<usize>,
    dir_baselines: Vec<(String, String)>,
    report_only: Option<PathBuf>,
    crash_child: Option<(PathBuf, PathBuf)>,
    /// Attribution-run filter: run only these workload ids (comma
    /// separated). A filtered run is a toggle-attribution artifact, never
    /// the publishable battery: its JSON carries partial_run, the report
    /// generator is skipped, and no measured README row may cite it.
    only: Vec<String>,
}

fn parse_args() -> Result<Args, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut out = Args {
        kind: RunKind::Full,
        out: PathBuf::from("bench/results/eval.json"),
        report_out: PathBuf::from("bench/results/eval-report.md"),
        pairs_override: None,
        dir_baselines: Vec::new(),
        report_only: None,
        crash_child: None,
        only: Vec::new(),
    };
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--smoke" => out.kind = RunKind::Smoke,
            "--full" => out.kind = RunKind::Full,
            "--out" => {
                i += 1;
                out.out = PathBuf::from(args.get(i).ok_or("--out needs a path")?);
            }
            "--report-out" => {
                i += 1;
                out.report_out = PathBuf::from(args.get(i).ok_or("--report-out needs a path")?);
            }
            "--pairs" => {
                i += 1;
                let n: usize = args.get(i).ok_or("--pairs needs a number")?.parse().map_err(|_| "--pairs needs a number")?;
                out.pairs_override = Some(n);
            }
            "--dir-baseline" => {
                i += 1;
                let spec = args.get(i).ok_or("--dir-baseline needs name=/mount/point")?;
                let (name, path) = spec.split_once('=').ok_or("--dir-baseline needs name=/mount/point")?;
                if name.is_empty() || path.is_empty() {
                    return Err("--dir-baseline needs name=/mount/point".into());
                }
                out.dir_baselines.push((name.to_string(), path.to_string()));
            }
            "--report-only" => {
                i += 1;
                out.report_only = Some(PathBuf::from(args.get(i).ok_or("--report-only needs a path")?));
            }
            "--crash-child" => {
                i += 1;
                let store = PathBuf::from(args.get(i).ok_or("--crash-child needs a store dir")?);
                i += 1;
                let hb = PathBuf::from(args.get(i).ok_or("--crash-child needs a heartbeat path")?);
                out.crash_child = Some((store, hb));
            }
            "--only" => {
                let spec = args.get(i + 1).ok_or("--only needs a comma-separated workload list")?;
                i += 1;
                out.only = spec.split(',').map(|w| w.trim().to_string()).filter(|w| !w.is_empty()).collect();
                if out.only.is_empty() {
                    return Err("--only needs a comma-separated workload list".into());
                }
                for id in &out.only {
                    if !crate::workloads::is_advertised(id) {
                        return Err(format!("--only: {id} is not an advertised workload id"));
                    }
                }
            }
            other => return Err(format!("unknown argument {other}")),
        }
        i += 1;
    }
    Ok(out)
}

fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("nodusfs-eval: {e}\nusage: nodusfs-eval [--smoke|--full] [--out P] [--report-out P] [--pairs N] [--only W1,W2] [--dir-baseline name=/mount]... [--report-only eval.json] [--crash-child STORE HB]");
            std::process::exit(2);
        }
    };

    // The crash child's mode: it runs the writer loop until killed.
    if let Some((store, hb)) = &args.crash_child {
        let code = crash::child_main(store, hb);
        std::process::exit(code);
    }

    // Report-only: validate + render from an existing JSON.
    if let Some(path) = &args.report_only {
        let raw = match std::fs::read_to_string(path) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("nodusfs-eval: cannot read {}: {e}", path.display());
                std::process::exit(2);
            }
        };
        let eval: Value = match serde_json::from_str(&raw) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("nodusfs-eval: {} is not valid JSON: {e}", path.display());
                std::process::exit(2);
            }
        };
        match report::render_from(&eval, &path.display().to_string()) {
            Ok(md) => {
                if let Some(parent) = args.report_out.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                std::fs::write(&args.report_out, md).unwrap();
                println!("nodusfs-eval: rendered {}", args.report_out.display());
            }
            Err(refusal) => {
                eprintln!("nodusfs-eval: {refusal}");
                std::process::exit(1);
            }
        }
        return;
    }

    // A campaign runs on a quiet machine, one at a time. Pairs below 4 are
    // refused: the statistical protocol is the product.
    if let Some(n) = args.pairs_override {
        if n < 4 {
            eprintln!("nodusfs-eval: --pairs {n} is below the N>=4 protocol; refusing");
            std::process::exit(2);
        }
    }

    let started = std::time::Instant::now();
    let mut scale = match args.kind {
        RunKind::Smoke => Scale::smoke(),
        RunKind::Full => Scale::full(),
    };
    if let Some(n) = args.pairs_override {
        scale.pairs = n;
    }
    let scale_note = if args.kind == RunKind::Smoke {
        "smoke scale: pipeline validation only; sizes reduced, protocol unchanged; never a publication number".to_string()
    } else {
        "full scale: the publishable campaign".to_string()
    };

    let root = new_work_root();
    let small_tree = root.join("fixture-tree");
    let big_tree = root.join("big-tree");
    build_transcript_tree(&small_tree, scale.transcripts);
    build_big_tree(&big_tree, scale.big_files);
    let ctx = SuiteCtx { root: root.clone(), small_tree, big_tree, scale: scale.clone() };

    eprintln!("nodusfs-eval: kind={} pairs={} work={}", args.kind.as_str(), ctx.scale.pairs, root.display());

    // Registry: defaults plus any --dir-baseline rows (the zero-code Linux
    // lane: ext4, overlayfs, JuiceFS, NFS, btrfs or ZFS mounts).
    let mut reg = registry::default_registry();
    for (name, path) in &args.dir_baselines {
        reg.backends.push(Box::new(DirBaseline::new(name.clone(), PathBuf::from(path))));
    }
    let subject = NodusDriver::new_subject();

    // Prepare backends; a failed prepare becomes failed cells with reasons,
    // never a silent gap and never a crash.
    let mut prepare_errors: BTreeMap<String, String> = BTreeMap::new();
    for backend in &reg.backends {
        if let Err(e) = backend.prepare(&ctx) {
            eprintln!("nodusfs-eval: backend {} prepare failed: {e}", backend.id());
            prepare_errors.insert(backend.id(), e);
        }
    }
    if let Err(e) = subject.prepare(&ctx) {
        eprintln!("nodusfs-eval: subject prepare failed: {e}");
        std::process::exit(1);
    }
    if std::env::var("NODUSFS_EVAL_DEBUG").is_ok() {
        eprintln!("DEBUG after prepares: {:?}", std::fs::read_dir(&root).map(|rd| rd.flatten().map(|e| e.file_name().to_string_lossy().to_string()).collect::<Vec<String>>()));
    }

    // Eval checks first: they gate the timing rows.
    let checks = run_all(&ctx);
    let mut gates: BTreeMap<String, bool> = BTreeMap::new();
    let mut checks_json = Map::new();
    let mut passed = 0u64;
    let mut failed = 0u64;
    for c in &checks {
        gates.insert(c.id.to_string(), c.status == "pass");
        if c.status == "pass" {
            passed += 1;
        } else {
            failed += 1;
            eprintln!("nodusfs-eval: eval check {} FAILED: {}", c.id, c.evidence);
        }
        checks_json.insert(
            c.id.to_string(),
            json!({ "id": c.id, "title": c.title, "status": c.status, "evidence": c.evidence, "ms": c.ms }),
        );
    }

    if std::env::var("NODUSFS_EVAL_DEBUG").is_ok() {
        eprintln!("DEBUG after checks: {:?}", std::fs::read_dir(&root).map(|rd| rd.flatten().map(|e| e.file_name().to_string_lossy().to_string()).collect::<Vec<String>>()));
    }

    // The battery.
    let battery = workloads::run_battery(&reg, &subject, &ctx, &gates, &prepare_errors, &args.only);

    // Teardown (RAM disk detach etc.), then the scratch root.
    for backend in &reg.backends {
        backend.cleanup();
    }
    subject.cleanup();

    let (sha, dirty) = git_commit_sha();
    let mut meta = json!({
        "ts_epoch_ms": epoch_ms(),
        "ts_iso": iso_now(),
        "run_kind": args.kind.as_str(),
        "pairs": ctx.scale.pairs,
        "order_rule": "alternating same-window pairs: pair 0 runs the baseline first, pair 1 NodusFS first, and so on; both sides of a pair run back to back",
        "warmup_rule": "one untimed warmup run per side per workload before the timed pairs; fixtures are built before the timed window; content seeds are pair-scoped so no run dedups against an earlier run inside the store",
        "commit_sha": sha,
        "worktree_dirty": dirty,
        "toolchain": rustc_version(),
        "host": host_specs(),
        "scale": ctx.scale.summary(),
        "scale_note": scale_note,
        "write_path": {
            "append_path": if std::env::var("NODUSFS_APPEND_TAIL").as_deref() == Ok("0") { "rechunk" } else { "tail" },
            "group_commit": std::env::var("NODUSFS_GROUP_COMMIT").as_deref() != Ok("0"),
        },
        "loss_lane_toggles": loss_lane_toggles(),
        "notes": [
            "cold-page cache control on macOS requires root; the cold-open context row is a fresh-store first open, the paired rows are the warm steady-state regime",
            "du rows measure apparent block usage; a clone's shared blocks may not show once",
            "NodusFS v0/v1 is a purpose-shaped store, not a drop-in mount: unsupported cells carry stated reasons, never invented numbers",
            "zero paid API spend; local-first CI via make verify",
        ],
    });
    if let Some(pairs) = args.pairs_override {
        meta["pairs_override"] = json!(pairs);
    }

    let mut eval = Map::new();
    eval.insert("schema".into(), json!("nodusfs-eval/1"));
    eval.insert("meta".into(), meta);
    eval.insert("ambient_start".into(), ambient_snapshot());
    eval.insert(
        "eval".into(),
        json!({
            "summary": { "passed": passed, "failed": failed },
            "checks": checks_json,
        }),
    );
    eval.insert("timing".into(), Value::Object(battery.timing));

    // The suite's own token-cost row: the FS bus moves payload without
    // prompt tokens; the words-in-prompt alternative is estimated, the 0 is
    // arithmetic.
    eval.insert(
        "honesty_labels".into(),
        json!({
            "vocabulary": ["measured", "replayed", "published", "estimated", "arithmetic"],
            "tokens_per_bus_message": {
                "value": 0,
                "label": "arithmetic",
                "note": "the payload never enters a prompt",
            },
            "words_in_prompt_alternative_per_16kib_message": {
                "value": 4096,
                "label": "estimated",
                "note": "estimated at 4 chars/token",
            },
        }),
    );

    if !args.only.is_empty() {
        eval.insert(
            "meta".into(),
            {
                let mut m = eval.get("meta").cloned().unwrap_or(json!({}));
                m["partial_run"] = json!({
                    "only": args.only,
                    "note": "toggle-attribution run: a filtered workload set with the full protocol (alternating same-window pairs, ambient per pair, gates run); not the publishable battery and never a README row",
                });
                m
            },
        );
    }
    let eval_value = Value::Object(eval);
    if let Some(parent) = args.out.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    std::fs::write(&args.out, serde_json::to_string_pretty(&eval_value).unwrap()).unwrap();

    if !args.only.is_empty() {
        // A filtered run writes its JSON and stops: no report render, no
        // published-summary confusion with the full battery.
        print_summary(&eval_value, started.elapsed().as_secs_f64());
        if std::env::var("NODUSFS_EVAL_KEEP_WORK").is_ok() {
            println!("work root kept: {}", root.display());
        } else {
            rm_rf(&root);
        }
        return;
    }

    // The report is generated from the JSON that was just written, through
    // the same validator the --report-only path uses: a refusal means no
    // report file exists.
    let rendered = match report::render_from(&eval_value, &args.out.display().to_string()) {
        Ok(md) => md,
        Err(refusal) => {
            eprintln!("nodusfs-eval: {refusal}");
            eprintln!("nodusfs-eval: the results JSON was written to {}, the report was NOT generated", args.out.display());
            std::process::exit(1);
        }
    };
    if let Some(parent) = args.report_out.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    std::fs::write(&args.report_out, rendered).unwrap();

    print_summary(&eval_value, started.elapsed().as_secs_f64());
    if std::env::var("NODUSFS_EVAL_KEEP_WORK").is_ok() {
        println!("work root kept: {}", root.display());
    } else {
        rm_rf(&root);
    }
}

/// The loss-lane pass's attribution toggles, recorded per run so every
/// number in an attribution JSON names the shape that produced it.
fn loss_lane_toggles() -> Value {
    let flag = |name: &str, default_on: bool| -> Value {
        let raw = std::env::var(name).unwrap_or_default();
        let on = if raw.is_empty() { default_on } else { raw != "0" };
        json!({ "env": name, "on": on })
    };
    json!({
        "hw_sha256": flag("NODUSFS_HW_SHA", true),
        "large_chunk_regime": flag("NODUSFS_LARGE_CHUNK_REGIME", true),
        "parallel_pipeline": flag("NODUSFS_PAR_PIPELINE", true),
        "legacy_stat_scan": flag("NODUSFS_LEGACY_STAT", false),
        "drop_par_sync": flag("NODUSFS_DROP_PAR_SYNC", true),
        "drop_skip_clean": flag("NODUSFS_DROP_SKIP_CLEAN", true),
        "seg_mmap_tail": flag("NODUSFS_SEG_MMAP", true),
        "read_par_copy": flag("NODUSFS_READ_PAR_COPY", true),
        "materialize_par": flag("NODUSFS_MATERIALIZE_PAR", true),
        "worker_cores": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1),
    })
}

fn print_summary(eval: &Value, wall_s: f64) {
    println!("== nodusfs-eval summary ==");
    println!(
        "eval gates: {} passed, {} failed",
        eval["eval"]["summary"]["passed"].as_u64().unwrap_or(0),
        eval["eval"]["summary"]["failed"].as_u64().unwrap_or(0)
    );
    if let Some(timing) = eval["timing"].as_object() {
        for (id, node) in timing {
            match node["status"].as_str() {
                Some("blocked") => println!("  {id}: BLOCKED (gate failed; no number published)"),
                Some("error") => println!("  {id}: ERROR"),
                _ => {
                    if node["ours_only"].as_bool() == Some(true) {
                        println!("  {id}: ours-only curve");
                    } else {
                        let rows = node["rows"].as_array().map(|a| a.len()).unwrap_or(0);
                        println!("  {id}: {rows} paired row(s)");
                    }
                }
            }
        }
    }
    println!("wall: {wall_s:.1} s");
}

#[allow(unused)]
fn _type_anchor(v: &NodusDriver) {
    let _ = v;
}
