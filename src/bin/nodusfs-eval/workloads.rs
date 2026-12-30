// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The workload battery and the same-window A/B pair engine. Every timing
//! workload runs as alternating pairs: one baseline run, one NodusFS run,
//! back to back in the same window, with which side goes first alternating
//! per pair, one untimed warmup per side per workload, and the ambient-load
//! snapshot recorded per pair. Medians and p95 land in the row next to the
//! full sample evidence, and every registered baseline gets an explicit
//! cell (measured, not applicable with a reason, or failed with a reason).

use crate::fixture::{ambient_snapshot, du_bytes, fill, median, median_f64, percentile_f64, rm_rf};
use crate::registry::{Backend, NodusDriver, Op, OpParams, Registry, Support, SuiteCtx};
use nodusfs::{AgentFs, AgentView, NodusStore, StoreConfig, SwarmView};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Metric {
    TimePerOp,
    OpsPerRate,
    BytesValue,
}

impl Metric {
    pub fn as_str(self) -> &'static str {
        match self {
            Metric::TimePerOp => "time_per_op",
            Metric::OpsPerRate => "ops_per_s",
            Metric::BytesValue => "bytes",
        }
    }
}

pub struct WorkloadDef {
    pub id: &'static str,
    pub title: &'static str,
    pub subject_op: Op,
    pub baseline_op: Op,
    pub metric: Metric,
    pub gates: &'static [&'static str],
    pub ours_only: bool,
    /// When set, the workload pairs against only these backends (the
    /// internal-control rows); every other registered backend gets an
    /// explicit not-applicable cell with the stated reason.
    pub sides_only: Option<&'static [&'static str]>,
    /// When set, the workload's "NodusFS" side runs on this registered
    /// backend instead of the main subject driver (the journal A/B pairs
    /// two matched fresh controls).
    pub subject_backend: Option<&'static str>,
    /// Backends excluded from this workload's sides (the internal controls
    /// carry their own dedicated workloads; the head-to-head rows stay clean).
    pub sides_exclude: Option<&'static [&'static str]>,
}

fn restricted_side_note() -> String {
    "this workload pairs the subject against the named internal control(s); the head-to-head rows for this op live in their own workloads".to_string()
}

/// The advertised battery. The report generator walks this list and refuses
/// to emit a report missing any of these workloads, so nothing the suite
/// advertises can be quietly dropped from a run.
pub const ADVERTISED: &[WorkloadDef] = &[
    WorkloadDef {
        id: "W_BOOT",
        title: "session boot (warm open vs the session-open ops)",
        subject_op: Op::Boot,
        baseline_op: Op::Boot,
        metric: Metric::TimePerOp,
        gates: &["E1"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: None,
    },
    WorkloadDef {
        id: "W_MATERIALIZE",
        title: "checkout-equivalent materialization",
        subject_op: Op::Materialize,
        baseline_op: Op::Materialize,
        metric: Metric::TimePerOp,
        gates: &["E1"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: None,
    },
    WorkloadDef {
        id: "W_CTX_READS",
        title: "first-token context reads (p50/p95)",
        subject_op: Op::CtxReads,
        baseline_op: Op::CtxReads,
        metric: Metric::TimePerOp,
        gates: &["E1"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: None,
    },
    WorkloadDef {
        id: "W_SMALL_WRITES",
        title: "small-file writes (2 KiB transcript shape)",
        subject_op: Op::SmallWrites,
        baseline_op: Op::SmallWrites,
        metric: Metric::OpsPerRate,
        gates: &["E1", "E2"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: Some(&["journal_on", "journal_off"]),
    },
    WorkloadDef {
        id: "W_APPENDS",
        title: "appends (N appends after N creates)",
        subject_op: Op::Appends,
        baseline_op: Op::Appends,
        metric: Metric::OpsPerRate,
        gates: &["E1", "E2"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: Some(&["journal_on", "journal_off"]),
    },
    WorkloadDef {
        id: "W_APPENDS_GROWING",
        title: "growing-file appends (one file appended N times, the ledger shape)",
        subject_op: Op::GrowingAppends,
        baseline_op: Op::GrowingAppends,
        metric: Metric::OpsPerRate,
        gates: &["E1", "E2"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: Some(&["journal_on", "journal_off"]),
    },
    WorkloadDef {
        id: "W_DEDUP",
        title: "dedup ratio (8 concurrent sessions, 90% shared)",
        subject_op: Op::DedupBytes,
        baseline_op: Op::DedupBytes,
        metric: Metric::BytesValue,
        gates: &["E1"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: None,
    },
    WorkloadDef {
        id: "W_LARGE_SEQ_WRITE",
        title: "large-file sequential write throughput (the known general-FS win, kept in)",
        subject_op: Op::LargeSeqWrite,
        baseline_op: Op::LargeSeqWrite,
        metric: Metric::TimePerOp,
        gates: &["E1"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: None,
    },
    WorkloadDef {
        id: "W_LARGE_SEQ_READ",
        title: "large-file sequential read throughput",
        subject_op: Op::LargeSeqRead,
        baseline_op: Op::LargeSeqRead,
        metric: Metric::TimePerOp,
        gates: &["E1"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: None,
    },
    WorkloadDef {
        id: "W_TEARDOWN",
        title: "teardown cost (discard one session)",
        subject_op: Op::Teardown,
        baseline_op: Op::Teardown,
        metric: Metric::TimePerOp,
        gates: &["E3"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: None,
    },
    WorkloadDef {
        id: "W_JOURNAL",
        title: "provenance journal overhead (matched controls: journal on vs off, fresh stores)",
        subject_op: Op::SmallWrites,
        baseline_op: Op::SmallWrites,
        metric: Metric::OpsPerRate,
        gates: &["E2"],
        ours_only: false,
        sides_only: Some(&["journal_off"]),
        subject_backend: Some("journal_on"),
        sides_exclude: None,
    },
    WorkloadDef {
        id: "W_BUS",
        title: "swarm bus roundtrip (publish, wake, read at the head)",
        subject_op: Op::BusRoundtrip,
        baseline_op: Op::BusRoundtrip,
        metric: Metric::TimePerOp,
        gates: &["E4"],
        ours_only: false,
        sides_only: None,
        subject_backend: None,
        sides_exclude: None,
    },
    WorkloadDef {
        id: "W_RAM",
        title: "RAM tier budget sweep (ours-only curve)",
        subject_op: Op::Boot,
        baseline_op: Op::Boot,
        metric: Metric::TimePerOp,
        gates: &["E5"],
        ours_only: true,
        sides_only: None,
        subject_backend: None,
        sides_exclude: None,
    },
    WorkloadDef {
        id: "W_SCALE",
        title: "swarm publish scaling N=2..16 (ours-only curve)",
        subject_op: Op::Boot,
        baseline_op: Op::Boot,
        metric: Metric::TimePerOp,
        gates: &["E4"],
        ours_only: true,
        sides_only: None,
        subject_backend: None,
        sides_exclude: None,
    },
];

fn subject_op_note(op: Op) -> &'static str {
    match op {
        Op::Boot => "open_session over the sealed session-tree layer, repeated opens each timed",
        Op::BootCold => "first open in a fresh store, including the one-time pack build",
        Op::Materialize => "materialize the sealed big-tree layer into a real directory",
        Op::CtxReads => "AgentView::read over the 10 context files after a warm pass",
        Op::SmallWrites => "AgentView::write of 2 KiB files, one batch append per write",
        Op::Appends => "AgentView::append after N untimed creates (tail-only path)",
        Op::GrowingAppends => "AgentView::append on one growing file, N times",
        Op::DedupBytes => "8 sessions commit the 90%-shared transcript shape; physical bytes stored",
        Op::LargeSeqWrite => "AgentView::write of the whole large buffer",
        Op::LargeSeqRead => "AgentView::read of the large file written in the same run",
        Op::Teardown => "open + one 4 KiB write + drop per session",
        Op::BusRoundtrip => "publish, wake on the bus generation, read at the new head",
    }
}

const ORDER_RULE: &str =
    "alternating same-window pairs: pair 0 runs the baseline first, pair 1 NodusFS first, and so on; both sides of a pair run back to back";

const WARMUP_RULE: &str =
    "one untimed warmup run per side per workload before the timed pairs; fixtures are built before the timed window; content seeds are pair-scoped so no run dedups against an earlier run inside the store";

// ---------------------------------------------------------------- stats

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

/// Samples arrive in nanoseconds; every reported time leaves in
/// microseconds. The ops/s rate derives from the raw nanosecond total.
fn stats_of(samples_ns: &[u64]) -> Value {
    let mut sorted = samples_ns.to_vec();
    sorted.sort_unstable();
    let n = sorted.len();
    let total_ns: u128 = samples_ns.iter().map(|v| *v as u128).sum();
    let ops_per_s = if total_ns > 0 && n > 1 { n as f64 / (total_ns as f64 / 1e9) } else { 0.0 };
    json!({
        "n": n,
        "median_us": round2(median(samples_ns) / 1000.0),
        "p95_us": round2(percentile_f64(
            samples_ns.iter().map(|v| *v as f64).collect::<Vec<f64>>(),
            0.95,
        ) / 1000.0),
        "min_us": round2(sorted.first().map(|v| *v as f64).unwrap_or(0.0) / 1000.0),
        "max_us": round2(sorted.last().map(|v| *v as f64).unwrap_or(0.0) / 1000.0),
        "ops_per_s": round1(ops_per_s),
    })
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

// ---------------------------------------------------------------- engine

/// True when `id` names an advertised workload (the --only filter's
/// validation).
pub fn is_advertised(id: &str) -> bool {
    ADVERTISED.iter().any(|d| d.id == id)
}

pub struct BatteryOut {
    pub timing: Map<String, Value>,
}

pub fn run_battery(
    registry: &Registry,
    subject: &NodusDriver,
    ctx: &SuiteCtx,
    gates: &BTreeMap<String, bool>,
    prepare_errors: &BTreeMap<String, String>,
    only: &[String],
) -> BatteryOut {
    let mut timing = Map::new();
    for def in ADVERTISED.iter().filter(|d| only.is_empty() || only.iter().any(|w| w == d.id)) {
        let t0 = std::time::Instant::now();
        let mut node = if def.ours_only {
            run_ours_only(def, subject, ctx, gates)
        } else {
            run_paired(def, registry, subject, ctx, gates, prepare_errors)
        };
        node["wall_s"] = json!(round1(t0.elapsed().as_secs_f64()));
        timing.insert(def.id.to_string(), node);
    }
    BatteryOut { timing }
}

fn gate_status_for(def: &WorkloadDef, gates: &BTreeMap<String, bool>) -> (String, Vec<String>) {
    let mut failed: Vec<String> = Vec::new();
    for g in def.gates {
        match gates.get(*g) {
            Some(true) => {}
            Some(false) => failed.push((*g).to_string()),
            None => failed.push(format!("{g} (missing)")),
        }
    }
    if failed.is_empty() {
        ("pass".into(), failed)
    } else {
        ("failed".into(), failed)
    }
}

fn run_ours_only(
    def: &WorkloadDef,
    subject: &NodusDriver,
    ctx: &SuiteCtx,
    gates: &BTreeMap<String, bool>,
) -> Value {
    let (gate_status, blocked_by) = gate_status_for(def, gates);
    let mut node = json!({
        "workload": def.id,
        "title": def.title,
        "metric": def.metric.as_str(),
        "ours_only": true,
        "sides_note": "no baseline rows: this curve is NodusFS-only by design (no comparable baseline op exists); the scoping is stated, not hidden",
        "gates": def.gates,
        "gate_status": gate_status,
    });
    if !blocked_by.is_empty() {
        node["status"] = json!("blocked");
        node["blocked_by"] = json!(blocked_by);
        return node;
    }
    let curve = match def.id {
        "W_RAM" => ram_sweep(ctx),
        "W_SCALE" => publish_scaling(subject, ctx),
        other => json!({ "error": format!("no curve runner for {other}") }),
    };
    node["curve"] = curve;
    node["label"] = json!("measured");
    node
}

fn make_params<'a>(ctx: &'a SuiteCtx, dir: &'a Path, pair_i: usize, large_buf: &'a [u8]) -> OpParams<'a> {
    OpParams { ctx, dir, pair_i, large_buf }
}

#[allow(clippy::too_many_arguments)]
fn run_paired(
    def: &WorkloadDef,
    registry: &Registry,
    subject: &NodusDriver,
    ctx: &SuiteCtx,
    gates: &BTreeMap<String, bool>,
    prepare_errors: &BTreeMap<String, String>,
) -> Value {
    let (gate_status, blocked_by) = gate_status_for(def, gates);
    let mut node = json!({
        "workload": def.id,
        "title": def.title,
        "metric": def.metric.as_str(),
        "subject_op": subject_op_note(def.subject_op),
        "gates": def.gates,
        "gate_status": gate_status,
        "pairs": ctx.scale.pairs,
        "order_rule": ORDER_RULE,
        "warmup_rule": WARMUP_RULE,
    });
    if !blocked_by.is_empty() {
        node["status"] = json!("blocked");
        node["blocked_by"] = json!(blocked_by);
        return node;
    }

    // The sides matrix: every registered backend gets an explicit cell.
    let mut sides: Vec<Value> = Vec::new();
    let mut measured: Vec<usize> = Vec::new();
    for (i, backend) in registry.backends.iter().enumerate() {
        let id = backend.id();
        if let Some(err) = prepare_errors.get(&id) {
            sides.push(json!({ "baseline": id, "status": "failed", "reason": format!("prepare failed: {err}") }));
            continue;
        }
        let family = backend.family();
        if let Some(excluded) = def.sides_exclude {
            if excluded.contains(&id.as_str()) {
                sides.push(json!({
                    "baseline": id, "family": family, "status": "not_applicable",
                    "reason": "this control's rows live in its own dedicated workload (W_JOURNAL); the head-to-head rows for this op stay clean",
                }));
                continue;
            }
        }
        if let Some(only) = def.sides_only {
            if !only.contains(&id.as_str()) {
                sides.push(json!({
                    "baseline": id, "family": family, "status": "not_applicable",
                    "reason": restricted_side_note(),
                }));
                continue;
            }
        }
        match backend.support(def.baseline_op) {
            Support::Yes => {
                sides.push(json!({ "baseline": id, "family": family, "status": "measured" }));
                measured.push(i);
            }
            Support::No(reason) => {
                sides.push(json!({ "baseline": id, "family": family, "status": "not_applicable", "reason": reason }));
            }
        }
    }
    // W_BOOT carries the cold-open context row before anything warms the
    // pack: the first open of the layer in the fresh subject store.
    if def.id == "W_BOOT" {
        let dir = crate::registry::backend_dir(ctx, "nodusfs");
        let p = make_params(ctx, &dir, 0, &[]);
        node["context"] = match subject.run(Op::BootCold, &p) {
            Ok(out) => json!({
                "cold_first_open_us": round2(out.samples_ns.first().map(|v| *v as f64).unwrap_or(0.0) / 1000.0),
                "op": subject_op_note(Op::BootCold),
                "label": "measured",
                "note": "single-sample context row, not a paired comparison; baselines carry a stated not-applicable reason for this cell",
            }),
            Err(e) => json!({ "error": e, "label": "measured" }),
        };
    }

    // Warmup: one untimed run per side per workload.
    let mut side_failed: BTreeMap<String, String> = BTreeMap::new();
    let empty_buf: Vec<u8> = Vec::new();
    {
        let (subject_backend, subject_dir) = resolve_subject(registry, subject, ctx, def);
        if let Err(e) = subject_backend.run(def.subject_op, &make_params(ctx, &subject_dir, 0, &empty_buf)) {
            node["status"] = json!("error");
            node["error"] = json!(format!("NodusFS warmup failed: {e}"));
            return node;
        }
        for &i in &measured {
            let backend = &registry.backends[i];
            let id = backend.id();
            let dir = crate::registry::backend_dir(ctx, &id);
            if let Err(e) = backend.run(def.baseline_op, &make_params(ctx, &dir, 0, &empty_buf)) {
                side_failed.insert(id, format!("warmup failed: {e}"));
            }
        }
    }
    for side in sides.iter_mut() {
        let id = side["baseline"].as_str().unwrap_or_default().to_string();
        if let Some(reason) = side_failed.get(&id) {
            side["status"] = json!("failed");
            side["reason"] = json!(reason);
        }
    }
    let measured: Vec<usize> = measured
        .into_iter()
        .filter(|i| !side_failed.contains_key(&registry.backends[*i].id()))
        .collect();

    // Per-side run state across the pairs.
    let mut subject_state = SideState {
        samples: Vec::new(),
        values: Vec::new(),
        pair_medians: Vec::new(),
        note: None,
        extra: None,
    };
    let mut baseline_states: BTreeMap<String, SideState> = BTreeMap::new();
    // For the journal workload, the journal dir's du is snapshotted before
    // the pairs so the context row reports the delta the workload itself
    // produced (the store's journal carries the whole run's records).
    let journal_dir = crate::registry::backend_dir(ctx, "journal_on").join("store").join("journal");
    let journal_before = if def.id == "W_JOURNAL" { du_bytes(&journal_dir) } else { 0 };
    let mut ambient_per_pair: Vec<Value> = Vec::new();

    for pair_i in 0..ctx.scale.pairs {
        let large_buf: Vec<u8> = if matches!(def.subject_op, Op::LargeSeqWrite | Op::LargeSeqRead) {
            let seed = if def.subject_op == Op::LargeSeqWrite { 30_000_000u64 } else { 31_000_000u64 };
            fill(seed + pair_i as u64 * 1_000_000, ctx.scale.large_seq_bytes as usize)
        } else {
            Vec::new()
        };
        ambient_per_pair.push(ambient_snapshot());

        // Order alternates: even pair runs the baseline first.
        let baseline_first = pair_i % 2 == 0;
        if baseline_first {
            for &i in &measured {
                run_baseline_side(
                    registry.backends[i].as_ref(), def, ctx, pair_i, &large_buf, &mut baseline_states,
                    &mut side_failed,
                );
            }
            run_subject_side(registry, subject, def, ctx, pair_i, &large_buf, &mut subject_state);
        } else {
            run_subject_side(registry, subject, def, ctx, pair_i, &large_buf, &mut subject_state);
            for &i in &measured {
                run_baseline_side(
                    registry.backends[i].as_ref(), def, ctx, pair_i, &large_buf, &mut baseline_states,
                    &mut side_failed,
                );
            }
        }
    }

    // Downgrade sides whose runs failed mid-battery.
    for side in sides.iter_mut() {
        let id = side["baseline"].as_str().unwrap_or_default().to_string();
        if let Some(reason) = side_failed.get(&id) {
            side["status"] = json!("failed");
            side["reason"] = json!(reason);
        }
    }

    node["sides"] = json!(sides);

    // Rows: one per measured side that survived the battery.
    let mut rows: Vec<Value> = Vec::new();
    for &i in &measured {
        let backend = &registry.backends[i];
        let id = backend.id();
        if side_failed.contains_key(&id) {
            continue;
        }
        let Some(b_state) = baseline_states.get(&id) else { continue };
        let title = backend.title();
        let note = b_state.note.clone().unwrap_or_default();
        let caveat = if note.starts_with(crate::registry::TMPFS_DEGRADED_PREFIX) {
            Some(note.clone())
        } else {
            None
        };
        let row = match def.metric {
            Metric::TimePerOp | Metric::OpsPerRate => {
                if b_state.samples.is_empty() || subject_state.samples.is_empty() {
                    continue;
                }
                let b_median = median(&b_state.samples);
                let s_median = median(&subject_state.samples);
                let ratio = if s_median > 0.0 { b_median / s_median } else { 0.0 };
                let mut pair_medians: Vec<Value> = Vec::new();
                for (k, s_med) in subject_state.pair_medians.iter().enumerate() {
                    if let Some(b_med) = b_state.pair_medians.get(k) {
                        pair_medians.push(json!({
                            "pair": k,
                            "baseline_us": round2(*b_med / 1000.0),
                            "nodusfs_us": round2(*s_med / 1000.0),
                        }));
                    }
                }
                json!({
                    "baseline": id,
                    "baseline_title": title,
                    "baseline_op": note,
                    "nodusfs_op": subject_state.note.clone().unwrap_or_default(),
                    "nodusfs": stats_of(&subject_state.samples),
                    "baseline_stats": stats_of(&b_state.samples),
                    "pair_medians_us": pair_medians,
                    "same_window_ratio": round3(ratio),
                    "ratio_direction": "baseline_median / nodusfs_median; above 1 means NodusFS faster",
                    "ambient": ambient_per_pair,
                    "caveat": caveat,
                    "label": "measured",
                    "gates": def.gates,
                    "gate_status": "pass",
                })
            }
            Metric::BytesValue => {
                if b_state.values.is_empty() || subject_state.values.is_empty() {
                    continue;
                }
                let b_median = median_f64(&b_state.values);
                let s_median = median_f64(&subject_state.values);
                let ratio = if b_median > 0.0 { s_median / b_median } else { 0.0 };
                json!({
                    "baseline": id,
                    "baseline_title": title,
                    "baseline_op": note,
                    "nodusfs_op": subject_state.note.clone().unwrap_or_default(),
                    "nodusfs_bytes_median": s_median,
                    "baseline_bytes_median": b_median,
                    "nodusfs_extras": subject_state.extra,
                    "baseline_extras": b_state.extra,
                    "same_window_ratio": round3(ratio),
                    "ratio_direction": "nodusfs_bytes / baseline_bytes; below 1 means NodusFS stores less",
                    "ambient": ambient_per_pair,
                    "caveat": caveat,
                    "label": "measured",
                    "gates": def.gates,
                    "gate_status": "pass",
                })
            }
        };
        rows.push(row);
    }
    node["rows"] = json!(rows);

    // Workload-specific context rows.
    if def.id == "W_SMALL_WRITES" && gate_status == "pass" {
        node["context"] = level1_context(ctx);
    }
    if def.id == "W_JOURNAL" && gate_status == "pass" {
        let delta = du_bytes(&journal_dir).saturating_sub(journal_before);
        let ops = ctx.scale.small_writes as f64 * ctx.scale.pairs as f64;
        node["context"] = json!({
            "journal_bytes_this_workload": delta,
            "journal_bytes_per_op": round2(delta as f64 / ops.max(1.0)),
            "note": "the journal dir's du delta across this workload's pairs on the journal-on control store (each timed write journals one record with its chunk addresses); the paired row above is the matched on/off A/B",
        });
    }
    node
}

fn run_baseline_side(
    backend: &dyn Backend,
    def: &WorkloadDef,
    ctx: &SuiteCtx,
    pair_i: usize,
    large_buf: &[u8],
    states: &mut BTreeMap<String, SideState>,
    side_failed: &mut BTreeMap<String, String>,
) {
    let id = backend.id();
    if side_failed.contains_key(&id) {
        return;
    }
    let dir = crate::registry::backend_dir(ctx, &id);
    let p = make_params(ctx, &dir, pair_i, large_buf);
    let state = states.entry(id.clone()).or_insert_with(|| SideState {
        samples: Vec::new(),
        values: Vec::new(),
        pair_medians: Vec::new(),
        note: None,
        extra: None,
    });
    match backend.run(def.baseline_op, &p) {
        Ok(out) => {
            if !out.samples_ns.is_empty() {
                state.pair_medians.push(median(&out.samples_ns));
                state.samples.extend(out.samples_ns);
            } else if !out.values.is_empty() {
                state.values.extend(out.values);
            }
            if state.note.is_none() {
                state.note = out.note.clone();
            }
            if out.extra.is_some() {
                state.extra = out.extra.clone();
            }
        }
        Err(e) => {
            side_failed.insert(id, e);
        }
    }
}

struct SideState {
    samples: Vec<u64>,
    values: Vec<f64>,
    pair_medians: Vec<f64>,
    note: Option<String>,
    extra: Option<Value>,
}

/// The workload's "NodusFS" side: the main subject driver, or a named
/// registered control (the journal A/B's matched fresh pair).
fn resolve_subject<'a>(
    registry: &'a Registry,
    subject: &'a NodusDriver,
    ctx: &SuiteCtx,
    def: &WorkloadDef,
) -> (&'a dyn Backend, PathBuf) {
    match def.subject_backend {
        Some(id) => {
            let backend = registry
                .backends
                .iter()
                .find(|b| b.id() == id)
                .unwrap_or_else(|| panic!("subject backend {id} not registered"));
            (backend.as_ref() as &dyn Backend, crate::registry::backend_dir(ctx, id))
        }
        None => (subject as &dyn Backend, crate::registry::backend_dir(ctx, "nodusfs")),
    }
}

fn run_subject_side(
    registry: &Registry,
    subject: &NodusDriver,
    def: &WorkloadDef,
    ctx: &SuiteCtx,
    pair_i: usize,
    large_buf: &[u8],
    state: &mut SideState,
) {
    let (backend, dir) = resolve_subject(registry, subject, ctx, def);
    let p = make_params(ctx, &dir, pair_i, large_buf);
    match backend.run(def.subject_op, &p) {
        Ok(out) => {
            if !out.samples_ns.is_empty() {
                state.pair_medians.push(median(&out.samples_ns));
                state.samples.extend(out.samples_ns);
            } else if !out.values.is_empty() {
                state.values.extend(out.values);
            }
            if state.note.is_none() {
                state.note = out.note.clone();
            }
            if out.extra.is_some() {
                state.extra = out.extra.clone();
            }
        }
        Err(e) => {
            eprintln!("nodusfs-eval: subject run failed at pair {pair_i}: {e}");
        }
    }
}

// ---------------------------------------------------------------- context rows

/// The zstd-1 variant of the small-write path: the store's compression
/// tradeoff priced in its own single window. The paired row above runs the
/// store default (zstd-3); this context row exists so the report can point
/// at the level tradeoff without pretending it was same-window paired.
fn level1_context(ctx: &SuiteCtx) -> Value {
    let dir = ctx.root.join("context-w4-level1");
    rm_rf(&dir);
    let cfg = StoreConfig {
        root: dir.join("store"),
        ram_budget_bytes: 256 * 1024 * 1024,
        journal_enabled: true,
        use_pack: false,
        compression_level: 1,
    };
    let store = match NodusStore::open(cfg) {
        Ok(s) => s,
        Err(e) => return json!({ "error": format!("{e}") }),
    };
    let mut view = match nodusfs::store::open_session_on(&store, None) {
        Ok(v) => v,
        Err(e) => return json!({ "error": format!("{e}") }),
    };
    let mut samples = Vec::new();
    for i in 0..ctx.scale.small_writes {
        let path = format!("scratch/f{i:05}.md");
        let data = crate::fixture::small_write_body(50_000, i);
        let (t, r) = crate::fixture::time_ns_arg(|| {
            AgentView::write(&mut view, &path, &data)
                .map_err(|e| format!("{e}"))
                .map(|_| ())
        });
        if r.is_err() {
            return json!({ "error": "level-1 write failed" });
        }
        samples.push(t);
    }
    let ops_per_s = ctx.scale.small_writes as f64
        / (samples.iter().map(|v| *v as u128).sum::<u128>() as f64 / 1e9);
    let st = stats_of(&samples);
    drop(view);
    rm_rf(&dir);
    json!({
        "zstd1_variant": {
            "ops_per_s": round1(ops_per_s),
            "median_us": st["median_us"],
            "p95_us": st["p95_us"],
            "note": "single-window context row at compression level 1; the paired row runs the store default (zstd-3)",
            "label": "measured",
        }
    })
}

// ---------------------------------------------------------------- ours-only

/// The RAM tier budget sweep (bench W6's shape): one fixed working set,
/// three budgets, the honest hit-rate story including the cyclic-sweep
/// worst case. Budgets are KiB; the working set is the big tree.
fn ram_sweep(ctx: &SuiteCtx) -> Value {
    let mut points = Vec::new();
    for budget_kib in [256u64, 1024, 4096] {
        let dir = ctx.root.join(format!("ours-ram-{budget_kib}"));
        rm_rf(&dir);
        let cfg = StoreConfig {
            root: dir.join("store"),
            ram_budget_bytes: budget_kib * 1024,
            journal_enabled: false,
            use_pack: false,
            compression_level: 3,
        };
        let store = match NodusStore::open(cfg) {
            Ok(s) => s,
            Err(e) => {
                points.push(json!({ "budget_kib": budget_kib, "error": format!("{e}") }));
                continue;
            }
        };
        let layer = match store.seal_snapshot(&ctx.big_tree) {
            Ok(l) => l,
            Err(e) => {
                points.push(json!({ "budget_kib": budget_kib, "error": format!("{e}") }));
                continue;
            }
        };
        let view = match nodusfs::store::open_session_on(&store, Some(layer)) {
            Ok(v) => v,
            Err(e) => {
                points.push(json!({ "budget_kib": budget_kib, "error": format!("{e}") }));
                continue;
            }
        };
        let mut paths: Vec<String> = (0..10).map(crate::fixture::ctx_path).collect();
        paths.extend((0..ctx.scale.transcripts).map(|t| format!("transcript/t{t:03}.md")));
        paths.extend(
            (0..ctx.scale.big_files.min(1000)).map(|f| format!("f{f:05}.dat")),
        );
        for _ in 0..3 {
            for p in &paths {
                let _ = AgentView::read(&view, p);
            }
        }
        let s = store.stats();
        // The agent-real hot set: the first 100 files, re-read after one
        // warm pass.
        let hot: Vec<String> = paths.iter().skip(10 + ctx.scale.transcripts).take(100).cloned().collect();
        for p in &hot {
            let _ = AgentView::read(&view, p);
        }
        let h_before = (s.ram_hits, s.ram_misses);
        for _ in 0..3 {
            for p in &hot {
                let _ = AgentView::read(&view, p);
            }
        }
        let s_after = store.stats();
        let hot_fetches = (s_after.ram_hits + s_after.ram_misses) - (h_before.0 + h_before.1);
        let hot_hits = s_after.ram_hits - h_before.0;
        let hot_rate = if hot_fetches > 0 { hot_hits as f64 / hot_fetches as f64 } else { 0.0 };
        let fetches = s.ram_hits + s.ram_misses;
        points.push(json!({
            "budget_kib": budget_kib,
            "full_set_hit_rate": round3(if fetches > 0 { s.ram_hits as f64 / fetches as f64 } else { 0.0 }),
            "hot_set_hit_rate": round3(hot_rate),
            "hot_set_files": hot.len(),
            "ram_bytes": s_after.ram_bytes,
            "budget_bytes": budget_kib * 1024,
            "hits_total": s_after.ram_hits,
            "misses_total": s_after.ram_misses,
            "evictions_total": s_after.ram_evictions,
            "store_chunks": s.chunks,
            "rss_kb": crate::fixture::rss_kb(),
        }));
        drop(view);
        drop(store);
        rm_rf(&dir);
    }
    json!({
        "working_set_note": "10 context files + 200 transcripts + up to 1000 big-tree files read 3 times (the cyclic full-set sweep is the honest LRU worst case: 0% there is the honest number), then a 100-file hot set re-read 3 times after one warm pass",
        "points": points,
    })
}

/// The publish-scaling curve: N writers on one namespace, each publishing
/// its own session; the aggregate saturates at the fsync-bound commit rate
/// and per-writer throughput falls as N grows (the head CAS serializes by
/// design). Median aggregate msgs/s over the reps per N.
fn publish_scaling(subject: &NodusDriver, ctx: &SuiteCtx) -> Value {
    let store = subject.store();
    let mut points = Vec::new();
    for &n in &ctx.scale.scaling_ns {
        let mut reps: Vec<f64> = Vec::new();
        for rep in 0..ctx.scale.scaling_reps {
            let ns = format!("eval-scale-n{n}-r{rep}");
            let seed_dir = subject.dir().join(format!("scale-seed-n{n}-r{rep}"));
            rm_rf(&seed_dir);
            let _ = std::fs::create_dir_all(seed_dir.join("shared"));
            let _ = std::fs::write(
                seed_dir.join("shared/prompt.md"),
                crate::fixture::body_text(600_000 + n as u64 * 100 + rep as u64, 8192),
            );
            if let Ok(seed_layer) = store.seal_snapshot(&seed_dir) {
                if let Ok(seed_manifest) = store.manifest_for(&seed_layer) {
                    let _ = store.swarm_commit(&ns, (*seed_manifest).clone(), None);
                }
            }
            let barrier = Arc::new(Barrier::new(n));
            let msgs = ctx.scale.scaling_msgs;
            let mut handles = Vec::new();
            let t0 = std::time::Instant::now();
            for w in 0..n {
                let store = store.clone();
                let barrier = barrier.clone();
                let ns = ns.clone();
                handles.push(std::thread::spawn(move || -> Result<(), String> {
                    let mut writer: Box<dyn SwarmView + Send> =
                        store.swarm_open(&ns).map_err(|e| format!("{e}"))?;
                    barrier.wait();
                    for i in 0..msgs {
                        let data = crate::fixture::scaling_message(0, i, w);
                        let path = format!("w{w}/msg-{i:03}.bin");
                        writer.write(&path, &data).map_err(|e| format!("{e}"))?;
                        writer.commit_to_swarm().map_err(|e| format!("{e}"))?;
                    }
                    Ok(())
                }));
            }
            let mut fail: Option<String> = None;
            for h in handles {
                match h.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => fail = Some(e),
                    Err(e) => fail = Some(format!("{e:?}")),
                }
            }
            let wall = t0.elapsed().as_secs_f64();
            rm_rf(&seed_dir);
            if let Some(e) = fail {
                points.push(json!({ "writers": n, "rep": rep, "error": e }));
                continue;
            }
            reps.push((n * ctx.scale.scaling_msgs) as f64 / wall);
        }
        if !reps.is_empty() {
            points.push(json!({
                "writers": n,
                "messages_per_writer": ctx.scale.scaling_msgs,
                "reps": reps.len(),
                "msgs_per_s_median": round1(median_f64(&reps)),
                "msgs_per_s_all": reps.iter().map(|v| round1(*v)).collect::<Vec<f64>>(),
            }));
        }
    }
    json!({
        "note": "each writer holds its own session on one namespace; publishes rebase onto the moving head (group commit batches the durability point); message bodies share an 8 KiB prefix per writer so cross-agent artifact overlap is priced in the store's dedup accounting",
        "points": points,
    })
}
