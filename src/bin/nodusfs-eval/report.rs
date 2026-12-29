// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The report generator: eval.json in, Markdown out, never hand-edited.
//! The generator is the honesty enforcement point: it refuses to emit a
//! report where any advertised workload is missing, any registered
//! baseline's cell is unaccounted (measured, not applicable with a stated
//! reason, or failed with a stated reason), any row lacks its honesty
//! label, or any gated row published while its gate failed. A refusal exits
//! nonzero with the list of violations and writes no file.

use crate::workloads::ADVERTISED;
use serde_json::Value;

pub fn render_from(eval: &Value, source: &str) -> Result<String, String> {
    validate(eval)?;
    Ok(render_markdown(eval, source))
}

fn validate(eval: &Value) -> Result<(), String> {
    let mut problems: Vec<String> = Vec::new();
    if eval["schema"].as_str() != Some("nodusfs-eval/1") {
        problems.push("schema field is not nodusfs-eval/1".into());
    }
    if eval["meta"].as_object().is_none() {
        problems.push("meta object missing".into());
    }
    let checks = eval["eval"]["checks"].as_object();
    if checks.is_none() {
        problems.push("eval.checks missing".into());
    }
    let timing = eval["timing"].as_object();
    if timing.is_none() {
        problems.push("timing object missing".into());
        return Err(refusal_text(problems));
    }
    let timing = timing.unwrap();

    for def in ADVERTISED {
        let node = match timing.get(def.id) {
            Some(n) => n,
            None => {
                problems.push(format!("advertised workload {id} missing from the run", id = def.id));
                continue;
            }
        };
        // Gate accounting: every gate the row names must exist as a check,
        // and a published row requires its gates green.
        for g in def.gates {
            match eval["eval"]["checks"].get(*g) {
                Some(c) => {
                    if c["status"].as_str() != Some("pass") && node["status"].as_str() != Some("blocked") {
                        problems.push(format!(
                            "{id} published while gate {g} is not green",
                            id = def.id,
                            g = g
                        ));
                    }
                }
                None => problems.push(format!("gate {g} of {id} has no check result", id = def.id)),
            }
        }
        if node["status"].as_str() == Some("blocked") {
            let blocked_by = node["blocked_by"].as_array().map(|a| a.len()).unwrap_or(0);
            if blocked_by == 0 {
                problems.push(format!("{id} is blocked but lists no failed gate", id = def.id));
            }
            continue;
        }
        if node["status"].as_str() == Some("error") {
            if node["error"].as_str().unwrap_or_default().is_empty() {
                problems.push(format!("{id} is an error node with no reason", id = def.id));
            }
            continue;
        }
        if def.ours_only {
            if node["curve"].as_object().is_none() {
                problems.push(format!("{id} is an ours-only curve with no curve data", id = def.id));
            }
            if node["label"].as_str().is_none() {
                problems.push(format!("{id} has no honesty label", id = def.id));
            }
            continue;
        }
        // Paired workload: every side accounted, every measured side has
        // exactly one row, every row labeled.
        let sides = match node["sides"].as_array() {
            Some(s) => s,
            None => {
                problems.push(format!("{id} has no sides matrix", id = def.id));
                continue;
            }
        };
        let mut measured_sides: Vec<String> = Vec::new();
        for side in sides {
            let id = side["baseline"].as_str().unwrap_or_default().to_string();
            match side["status"].as_str() {
                Some("measured") => measured_sides.push(id.clone()),
                Some("not_applicable") | Some("failed") => {
                    if side["reason"].as_str().unwrap_or_default().is_empty() {
                        problems.push(format!(
                            "{w}: side {id} is not applicable with no stated reason",
                            w = def.id
                        ));
                    }
                }
                _ => problems.push(format!("{w}: side {id} has no status", w = def.id)),
            }
        }
        let mut seen: Vec<String> = Vec::new();
        let rows = node["rows"].as_array().map(|a| a.as_slice()).unwrap_or(&[]);
        for row in rows {
            let id = row["baseline"].as_str().unwrap_or_default().to_string();
            seen.push(id.clone());
            if row["label"].as_str().is_none() {
                problems.push(format!("{w}: row {id} has no honesty label", w = def.id, id = id));
            }
            if row["gate_status"].as_str() != Some("pass") {
                problems.push(format!("{w}: row {id} published with gate_status not pass", w = def.id, id = id));
            }
            if !measured_sides.contains(&id) {
                problems.push(format!(
                    "{w}: row {id} exists but the side is not marked measured",
                    w = def.id
                ));
            }
            let metric = node["metric"].as_str().unwrap_or("time_per_op");
            let stats_ok = if metric == "bytes" {
                row["nodusfs_bytes_median"].is_number() && row["baseline_bytes_median"].is_number()
            } else {
                row["nodusfs"].as_object().is_some()
            };
            if !stats_ok {
                problems.push(format!("{w}: row {id} has no NodusFS stats", w = def.id, id = id));
            }
        }
        for id in &measured_sides {
            if !seen.contains(id) {
                problems.push(format!(
                    "{w}: side {id} is marked measured but has no row",
                    w = def.id
                ));
            }
        }
        let mut uniq = seen.clone();
        uniq.sort();
        uniq.dedup();
        if uniq.len() != seen.len() {
            problems.push(format!("{w}: duplicate rows for a side", w = def.id));
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(refusal_text(problems))
    }
}

fn refusal_text(problems: Vec<String>) -> String {
    format!(
        "the report generator refused to emit a report ({} problem(s)):\n{}",
        problems.len(),
        problems
            .iter()
            .map(|p| format!("- {p}"))
            .collect::<Vec<String>>()
            .join("\n")
    )
}

// ---------------------------------------------------------------- rendering

fn comma(n: f64) -> String {
    let rounded = (n * 100.0).round() / 100.0;
    let int = rounded.trunc() as i64;
    let frac = ((rounded - rounded.trunc()).abs() * 100.0).round() as i64;
    let int_str = int
        .to_string()
        .as_bytes()
        .rchunks(3)
        .rev()
        .map(|c| String::from_utf8_lossy(c).to_string())
        .collect::<Vec<String>>()
        .join(",");
    if frac > 0 {
        format!("{int_str}.{frac:02}")
    } else {
        int_str
    }
}

fn human_bytes(b: f64) -> String {
    let (v, unit) = if b >= 1024.0 * 1024.0 * 1024.0 {
        (b / 1024.0 / 1024.0 / 1024.0, "GB")
    } else if b >= 1024.0 * 1024.0 {
        (b / 1024.0 / 1024.0, "MB")
    } else if b >= 1024.0 {
        (b / 1024.0, "KB")
    } else {
        (b, "B")
    };
    format!("{:.2} {}", v, unit)
}

fn us(v: f64) -> String {
    if v >= 1_000_000.0 {
        format!("{:.2} s", v / 1_000_000.0)
    } else if v >= 1_000.0 {
        format!("{:.2} ms", v / 1_000.0)
    } else {
        format!("{:.2} us", v)
    }
}

fn stats_cell(s: &Value, metric: &str) -> String {
    let median = s["median_us"].as_f64().unwrap_or(0.0);
    let p95 = s["p95_us"].as_f64().unwrap_or(0.0);
    let n = s["n"].as_u64().unwrap_or(0);
    match metric {
        "ops_per_s" => {
            let ops = s["ops_per_s"].as_f64().unwrap_or(0.0);
            format!("{} ops/s (p50 {})", comma(ops), us(median))
        }
        _ => format!("p50 {} / p95 {} (n={})", us(median), us(p95), n),
    }
}

fn evidence_summary(e: &Value) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(obj) = e.as_object() {
        for (k, v) in obj {
            if k == "claim" {
                continue;
            }
            match v {
                Value::Bool(b) => parts.push(format!("{k}: {b}")),
                Value::Number(n) => parts.push(format!("{k}: {n}")),
                Value::String(s) if s.len() < 80 => parts.push(format!("{k}: {s}")),
                Value::Array(a) if a.len() < 6 => parts.push(format!("{k}: {}", comma(a.len() as f64))),
                Value::Object(_) | Value::Array(_) | Value::Null => {}
                _ => {}
            }
        }
    }
    parts.join("; ")
}

fn render_markdown(eval: &Value, source: &str) -> String {
    let mut out = String::new();
    let meta = &eval["meta"];
    let host = &meta["host"];
    out.push_str("# NodusFS eval report\n\n");
    out.push_str(&format!(
        "Generated by nodusfs-eval from {} at {} (schema {}).\n\n",
        source,
        meta["ts_iso"].as_str().unwrap_or("unknown"),
        eval["schema"].as_str().unwrap_or("?")
    ));
    out.push_str(&format!(
        "Run: **{}** scale, {} alternating same-window pairs per row. Commit: `{}` (worktree dirty: {}). Host: {} on {} ({} cores). Toolchain: {}.\n\n",
        meta["run_kind"].as_str().unwrap_or("?"),
        meta["pairs"].as_u64().unwrap_or(0),
        meta["commit_sha"].as_str().unwrap_or("unknown"),
        meta["worktree_dirty"].as_bool().unwrap_or(false),
        host["cpu"].as_str().unwrap_or("unknown cpu"),
        host["os"].as_str().unwrap_or("unknown os"),
        host["cores"].as_u64().unwrap_or(0),
        meta["toolchain"].as_str().unwrap_or("rust"),
    ));
    out.push_str(&format!(
        "Write path under test: appends on the {} path, group commit {}.\n\n",
        meta["write_path"]["append_path"].as_str().unwrap_or("tail"),
        if meta["write_path"]["group_commit"].as_bool().unwrap_or(true) { "on" } else { "off" }
    ));
    out.push_str(&format!(
        "Ambient at run start: {} (swap: {})\n\n",
        eval["ambient_start"]["load_sample"].as_str().unwrap_or("unknown"),
        eval["ambient_start"]["swap"].as_str().unwrap_or("unknown")
    ));
    out.push_str(&format!(
        "Order rule: {}\n\nWarmup rule: {}\n\n",
        meta["order_rule"].as_str().unwrap_or(""),
        meta["warmup_rule"].as_str().unwrap_or("")
    ));
    out.push_str(
        "How to read this report: every number is **measured** here unless a row says otherwise; \
the honesty label vocabulary is measured / replayed / published / estimated / arithmetic. \
Rows where NodusFS loses stay in the tables. Baseline cells that are not run carry a stated \
reason (they are never silently dropped). Timing rows are only published when the eval \
checks that gate them pass.\n\n",
    );

    // Eval gates.
    out.push_str("## Evaluation gates\n\n");
    out.push_str("These checks gate the timing rows: a timing row is only published when the checks it names pass.\n\n");
    out.push_str("| check | verifies | status | time | evidence |\n|---|---|---|---|---|\n");
    if let Some(checks) = eval["eval"]["checks"].as_object() {
        for (id, c) in checks {
            out.push_str(&format!(
                "| {} | {} | **{}** | {} ms | {} |\n",
                id,
                c["title"].as_str().unwrap_or(""),
                c["status"].as_str().unwrap_or("?"),
                c["ms"].as_u64().unwrap_or(0),
                evidence_summary(&c["evidence"]),
            ));
        }
    }
    let passed = eval["eval"]["summary"]["passed"].as_u64().unwrap_or(0);
    let failed = eval["eval"]["summary"]["failed"].as_u64().unwrap_or(0);
    out.push_str(&format!("\n{} passed, {} failed.\n\n", passed, failed));

    // Timing battery.
    out.push_str("## Timing battery\n\n");
    let timing = eval["timing"].as_object().cloned().unwrap_or_default();
    for def in ADVERTISED {
        let node = &timing[def.id];
        out.push_str(&format!("### {}: {}\n\n", def.id, def.title));
        if node["status"].as_str() == Some("blocked") {
            let gates: Vec<String> = node["blocked_by"]
                .as_array()
                .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
                .unwrap_or_default();
            out.push_str(&format!(
                "**BLOCKED**: eval gate(s) {} failed, so the timing row is withheld. No number is published from a failed gate.\n\n",
                gates.join(", ")
            ));
            continue;
        }
        if node["status"].as_str() == Some("error") {
            out.push_str(&format!(
                "**ERROR**: {}. No row is published.\n\n",
                node["error"].as_str().unwrap_or("unknown")
            ));
            continue;
        }
        if node["ours_only"].as_bool() == Some(true) {
            out.push_str("Ours-only curve: no baseline row exists for this workload by design (there is no comparable baseline op); the scoping is stated rather than hidden.\n\n");
            if let Some(points) = node["curve"]["points"].as_array() {
                out.push_str("| point | values |\n|---|---|\n");
                for p in points {
                    let mut vals: Vec<String> = Vec::new();
                    if let Some(obj) = p.as_object() {
                        for (k, v) in obj {
                            if k == "error" {
                                vals.push(format!("**error**: {}", v.as_str().unwrap_or("?")));
                            } else {
                                match v {
                                    Value::Number(n) => vals.push(format!("{k}: {n}")),
                                    Value::Bool(b) => vals.push(format!("{k}: {b}")),
                                    Value::String(s) => vals.push(format!("{k}: {s}")),
                                    Value::Array(a) => vals.push(format!(
                                        "{k}: [{}]",
                                        a.iter()
                                            .map(|x| format!("{}", x.as_f64().unwrap_or(0.0)))
                                            .collect::<Vec<String>>()
                                            .join(", ")
                                    )),
                                    _ => {}
                                }
                            }
                        }
                    }
                    let point_id = p["writers"]
                        .as_u64()
                        .or(p["budget_kib"].as_u64())
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "?".to_string());
                    out.push_str(&format!("| {} | {} |\n", point_id, vals.join("; ")));
                }
                out.push('\n');
            }
            out.push_str(&format!(
                "{}\n\n",
                node["curve"]["note"].as_str().or(node["curve"]["working_set_note"].as_str()).unwrap_or("")
            ));
            continue;
        }
        out.push_str(&format!(
            "NodusFS op: {}. Pairs: {}. Gates: {} ({}).\n\n",
            node["subject_op"].as_str().unwrap_or(""),
            node["pairs"].as_u64().unwrap_or(0),
            node["gates"]
                .as_array()
                .map(|a| a.iter().filter_map(|v| v.as_str()).collect::<Vec<&str>>().join(", "))
                .unwrap_or_default(),
            node["gate_status"].as_str().unwrap_or("?"),
        ));
        let metric = node["metric"].as_str().unwrap_or("time_per_op");
        let ratio_col = match metric {
            "bytes" => "stored-bytes ratio (NodusFS / baseline; lower is less disk)",
            _ => "same-window ratio (baseline / NodusFS; higher is faster)",
        };
        out.push_str(&format!(
            "| baseline | baseline op | NodusFS | baseline | {ratio_col} | label |\n|---|---|---|---|---|---|\n"
        ));
        for row in node["rows"].as_array().unwrap_or(&vec![]) {
            let id = row["baseline"].as_str().unwrap_or("");
            let op = row["baseline_op"].as_str().unwrap_or("");
            let nodusfs_cell = match metric {
                "bytes" => human_bytes(row["nodusfs_bytes_median"].as_f64().unwrap_or(0.0)),
                m => stats_cell(&row["nodusfs"], m),
            };
            let baseline_cell = match metric {
                "bytes" => human_bytes(row["baseline_bytes_median"].as_f64().unwrap_or(0.0)),
                m => stats_cell(&row["baseline_stats"], m),
            };
            let ratio = row["same_window_ratio"].as_f64().unwrap_or(0.0);
            let ratio_cell = match metric {
                "bytes" => format!("{:.3}x", ratio),
                _ => format!("{:.2}x", ratio),
            };
            out.push_str(&format!(
                "| **{id}** | {op} | {} | {} | {} | {} |\n",
                nodusfs_cell,
                baseline_cell,
                ratio_cell,
                row["label"].as_str().unwrap_or("measured"),
            ));
        }
        out.push('\n');
        let caveats: Vec<String> = node["rows"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|r| r["caveat"].as_str().map(String::from))
            .collect();
        if !caveats.is_empty() {
            out.push_str("Row caveats (machine scoping the row itself declares):\n\n");
            for c in caveats {
                out.push_str(&format!("- {c}\n"));
            }
            out.push('\n');
        }
        // The cells that were not run, with their stated reasons.
        let mut not_run: Vec<String> = Vec::new();
        for side in node["sides"].as_array().unwrap_or(&vec![]) {
            let status = side["status"].as_str().unwrap_or_default();
            if status == "not_applicable" {
                not_run.push(format!(
                    "{}: {}",
                    side["baseline"].as_str().unwrap_or("?"),
                    side["reason"].as_str().unwrap_or("")
                ));
            } else if status == "failed" {
                not_run.push(format!(
                    "**failed**: {}: {}",
                    side["baseline"].as_str().unwrap_or("?"),
                    side["reason"].as_str().unwrap_or("")
                ));
            }
        }
        if !not_run.is_empty() {
            out.push_str("Not run, with reasons:\n\n");
            for r in not_run {
                out.push_str(&format!("- {r}\n"));
            }
            out.push('\n');
        }
        if let Some(ctx) = node["context"].as_object() {
            out.push_str("Context rows:\n\n");
            for (k, v) in ctx {
                match v {
                    Value::Object(o) => {
                        let mut parts: Vec<String> = Vec::new();
                        for (kk, vv) in o {
                            match vv {
                                Value::Number(n) => parts.push(format!("{kk}: {n}")),
                                Value::Bool(b) => parts.push(format!("{kk}: {b}")),
                                Value::String(s) if s.len() < 120 => parts.push(format!("{kk}: {s}")),
                                _ => {}
                            }
                        }
                        out.push_str(&format!("- **{k}**: {}\n", parts.join("; ")));
                    }
                    Value::Number(n) => out.push_str(&format!("- **{k}**: {n}\n")),
                    Value::String(s) => out.push_str(&format!("- **{k}**: {s}\n")),
                    _ => {}
                }
            }
            out.push('\n');
        }
    }

    out.push_str("## Honesty\n\n");
    out.push_str(&format!(
        "Labels used in this report: measured (this run, this device). The eval checks that passed gate the rows above; the generator refuses to emit a report missing any advertised workload or any registered baseline cell without a stated reason. Machine-readable evidence: bench/results/eval.json (schema {}), including every sample array, per-pair ambient snapshots, and the sides matrix.\n\n",
        eval["schema"].as_str().unwrap_or("?")
    ));
    out.push_str(&format!(
        "Scale of record: {} ({}). Reproduce with `make eval` (full) or `make eval-smoke` (pipeline smoke, never a publication number).\n",
        meta["run_kind"].as_str().unwrap_or("?"),
        meta["scale_note"].as_str().unwrap_or("")
    ));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn complete_eval() -> Value {
        json!({
            "schema": "nodusfs-eval/1",
            "meta": { "ts_iso": "t", "run_kind": "smoke", "pairs": 4, "commit_sha": "abc", "worktree_dirty": false,
                      "host": {"cpu": "c", "os": "o", "cores": 1}, "toolchain": "r",
                      "order_rule": "x", "warmup_rule": "y",
                      "write_path": {"append_path": "tail", "group_commit": true} },
            "ambient_start": {"load_sample": "l", "swap": "s"},
            "eval": { "summary": {"passed": 5, "failed": 0}, "checks": {
                "E1": {"title": "t", "status": "pass", "ms": 1, "evidence": {}},
                "E2": {"title": "t", "status": "pass", "ms": 1, "evidence": {}},
                "E3": {"title": "t", "status": "pass", "ms": 1, "evidence": {}},
                "E4": {"title": "t", "status": "pass", "ms": 1, "evidence": {}},
                "E5": {"title": "t", "status": "pass", "ms": 1, "evidence": {}},
            }},
            "timing": {
                "W_BOOT": {
                    "workload": "W_BOOT", "metric": "time_per_op", "subject_op": "open", "pairs": 4,
                    "gates": ["E1"], "gate_status": "pass",
                    "sides": [
                        {"baseline": "apfs", "status": "measured"},
                        {"baseline": "cp_r", "status": "measured"},
                        {"baseline": "cp_c", "status": "not_applicable", "reason": "clonefile row covers it"},
                        {"baseline": "uds_echo", "status": "not_applicable", "reason": "control exists for the bus row"}
                    ],
                    "rows": [
                        {"baseline": "apfs", "nodusfs": {"n": 40, "median_us": 2.9, "p95_us": 4.0, "min_us": 2.0, "max_us": 9.0, "ops_per_s": 0.0},
                         "baseline_stats": {"n": 40, "median_us": 11.0, "p95_us": 14.0, "min_us": 9.0, "max_us": 20.0, "ops_per_s": 0.0},
                         "same_window_ratio": 3.79, "ambient": [], "label": "measured", "gate_status": "pass"},
                        {"baseline": "cp_r", "nodusfs": {"n": 40, "median_us": 2.9, "p95_us": 4.0, "min_us": 2.0, "max_us": 9.0, "ops_per_s": 0.0},
                         "baseline_stats": {"n": 40, "median_us": 34000.0, "p95_us": 35000.0, "min_us": 30000.0, "max_us": 40000.0, "ops_per_s": 0.0},
                         "same_window_ratio": 11724.14, "ambient": [], "label": "measured", "gate_status": "pass"}
                    ],
                    "context": {"cold_first_open_us": 18000.0}
                },
                "W_MATERIALIZE": blocked(),
                "W_CTX_READS": blocked(),
                "W_SMALL_WRITES": blocked(),
                "W_APPENDS": blocked(),
                "W_APPENDS_GROWING": blocked(),
                "W_DEDUP": blocked(),
                "W_LARGE_SEQ_WRITE": blocked(),
                "W_LARGE_SEQ_READ": blocked(),
                "W_TEARDOWN": blocked(),
                "W_JOURNAL": blocked(),
                "W_BUS": blocked(),
                "W_RAM": {"workload": "W_RAM", "ours_only": true, "curve": {"points": [{"budget_kib": 256}]}, "gates": ["E5"], "gate_status": "pass", "label": "measured"},
                "W_SCALE": {"workload": "W_SCALE", "ours_only": true, "curve": {"points": [{"writers": 2}]}, "gates": ["E4"], "gate_status": "pass", "label": "measured"}
            }
        })
    }

    fn blocked() -> Value {
        json!({ "workload": "x", "status": "blocked", "blocked_by": ["E4"], "gates": ["E4"], "gate_status": "failed" })
    }

    #[test]
    fn a_complete_eval_renders() {
        let out = render_from(&complete_eval(), "bench/results/eval.json").unwrap();
        assert!(out.contains("# NodusFS eval report"));
        assert!(out.contains("### W_BOOT"));
        assert!(out.contains("Not run, with reasons:"));
        assert!(out.contains("clonefile row covers it"));
    }

    #[test]
    fn a_missing_workload_is_refused() {
        let mut eval = complete_eval();
        eval["timing"].as_object_mut().unwrap().remove("W_BOOT");
        let err = render_from(&eval, "bench/results/eval.json").unwrap_err();
        assert!(err.contains("W_BOOT missing"), "{err}");
    }

    #[test]
    fn a_missing_side_is_refused() {
        let mut eval = complete_eval();
        eval["timing"]["W_BOOT"]["rows"]
            .as_array_mut()
            .unwrap()
            .retain(|r| r["baseline"].as_str() != Some("cp_r"));
        let err = render_from(&eval, "bench/results/eval.json").unwrap_err();
        assert!(err.contains("no row"), "{err}");
    }

    #[test]
    fn a_side_without_a_stated_reason_is_refused() {
        let mut eval = complete_eval();
        let sides = eval["timing"]["W_BOOT"]["sides"].as_array_mut().unwrap();
        for side in sides.iter_mut() {
            if side["baseline"].as_str() == Some("cp_c") {
                side["reason"] = json!("");
            }
        }
        let err = render_from(&eval, "bench/results/eval.json").unwrap_err();
        assert!(err.contains("no stated reason"), "{err}");
    }

    #[test]
    fn a_row_caveat_renders_under_the_table() {
        let mut eval = complete_eval();
        eval["timing"]["W_BOOT"]["rows"][0]["caveat"] =
            json!("[not-a-tmpfs-row on this machine] (no tmpfs mount available) open the prepared session tree");
        let out = render_from(&eval, "bench/results/eval.json").unwrap();
        assert!(out.contains("Row caveats"), "{out}");
        assert!(out.contains("not-a-tmpfs-row on this machine"));
    }

    #[test]
    fn a_row_without_label_is_refused() {
        let mut eval = complete_eval();
        eval["timing"]["W_BOOT"]["rows"][0]
            .as_object_mut()
            .unwrap()
            .remove("label");
        let err = render_from(&eval, "bench/results/eval.json").unwrap_err();
        assert!(err.contains("no honesty label"), "{err}");
    }

    #[test]
    fn a_published_row_with_a_failed_gate_is_refused() {
        let mut eval = complete_eval();
        eval["eval"]["checks"]["E1"]["status"] = json!("fail");
        let err = render_from(&eval, "bench/results/eval.json").unwrap_err();
        assert!(err.contains("while gate E1 is not green"), "{err}");
    }

    #[test]
    fn a_blocked_row_with_no_failed_gate_is_refused() {
        let mut eval = complete_eval();
        eval["timing"]["W_MATERIALIZE"]["blocked_by"] = json!([]);
        let err = render_from(&eval, "bench/results/eval.json").unwrap_err();
        assert!(err.contains("blocked but lists no failed gate"), "{err}");
    }

    #[test]
    fn a_bad_schema_is_refused() {
        let mut eval = complete_eval();
        eval["schema"] = json!("other/9");
        let err = render_from(&eval, "bench/results/eval.json").unwrap_err();
        assert!(err.contains("schema"), "{err}");
    }
}
