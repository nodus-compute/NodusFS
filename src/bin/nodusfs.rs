// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! `nodusfs`: POSIX trees on NodusFS, locally and over the network service.
//!
//!   nodusfs seal STORE_DIR SRC_DIR                  print the layer id of SRC_DIR's tree
//!   nodusfs materialize STORE_DIR LAYER DEST_DIR    write a sealed tree into DEST_DIR
//!   nodusfs serve --store DIR --listen ADDR --secret-file FILE [--max-tree-mib N]
//!   nodusfs token --secret-file FILE --ns NS --perm r|rw
//!   nodusfs pull --url URL --token-file FILE --root DIR --index FILE [--owner UID:GID] [--skip-existing]
//!                [--jobs N] [--max-mib N]
//!   nodusfs mount --store DIR --upper DIR [--layer ID | --ns NS] [--layer-out FILE] [--publish-ns NS] [--threads N]
//!                MOUNTPOINT                     (Linux, built with --features mount; commits on unmount)
//!   nodusfs fork --store DIR --ns NS [--layer ID] [--owner UID:GID] DIR...
//!                                                 one overlayfs view per agent in DIR/merged (Linux, root)
//!   nodusfs join --store DIR DIR...                 publish each fork's changes; exit 3 on a conflict (Linux)
//!   nodusfs drop --store DIR DIR...                 discard forks (Linux)
//!   nodusfs publish --store DIR                     build layers for joined generations (Linux)
//!   nodusfs run --store DIR [--from DIR] [--ns NS] -- CMD...
//!                                                 fork, run CMD in the fork, join what it changed; no root needed (Linux)
//!   nodusfs export --store DIR [--ns NS] DEST       publish, then write the namespace's tree to DEST (Linux)
//!   nodusfs gc --store DIR [--keep-heads 16] [--keep-layers ID,ID...] [--dry-run]
//!                                                 reclaim layers and chunks no head, recent head or pin uses
//!   nodusfs pin|unpin --store DIR LAYER             keep a layer (and its chunks) through gc
//!   nodusfs push --url URL --token-file FILE --root DIR --index FILE [--jobs N] [--max-upload-mib N] PREFIX...
//!   nodusfs pack-seal --src DIR --out PATH [--hot-paths P1,P2] [--hot-mib 32]
//!   nodusfs pack-wake --dest DIR [--pack FILE | --sha SHA256] [--l1 DIR] [--l2 URLS] [--l3 URL] [--hot-slab-end N] [--full]
//!   nodusfs pack-serve --packs DIR --listen ADDR [--heads-file FILE]
//!   nodusfs pack-bench

use nodusfs::net;
use nodusfs::pack::{
    hydrate_full_pack_to_dir, materialize_hot_slab, seal_dir_to_sleep_pack, wake_hot_slab_to_dir,
    FencedPackRegistry, HotSlabConfig, PackEntryInput, PackPageInput, SleepPackBuilder, PAGE_SIZE,
};
use nodusfs::pack_net::{
    CommitHeadRequest, KeepAliveRangeClient, PackRangeServer, TieredPackHydrator,
};
use nodusfs::posix::{self, MaterializeOptions};
use nodusfs::{LayerId, StoreConfig};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

fn die(msg: impl std::fmt::Display) -> ! {
    eprintln!("nodusfs: {msg}");
    std::process::exit(1)
}

/// `--flag value` options, bare `--switch` flags and positional arguments.
struct Args {
    opts: HashMap<String, String>,
    flags: Vec<String>,
    rest: Vec<String>,
}

fn parse(args: &[String], switches: &[&str]) -> Args {
    let (mut opts, mut flags, mut rest) = (HashMap::new(), Vec::new(), Vec::new());
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if let Some(name) = a.strip_prefix("--") {
            if switches.contains(&name) {
                flags.push(name.to_owned());
            } else {
                let v = it.next().unwrap_or_else(|| die(format!("--{name} needs a value")));
                opts.insert(name.to_owned(), v.clone());
            }
        } else {
            rest.push(a.clone());
        }
    }
    Args { opts, flags, rest }
}

impl Args {
    fn req(&self, k: &str) -> String {
        self.opts.get(k).cloned().unwrap_or_else(|| die(format!("--{k} is required")))
    }
    fn num(&self, k: &str, default: u64) -> u64 {
        self.opts.get(k).map(|v| v.parse().unwrap_or_else(|_| die(format!("--{k} must be a number")))).unwrap_or(default)
    }
    fn file(&self, k: &str) -> String {
        let p = self.req(k);
        std::fs::read_to_string(&p).unwrap_or_else(|e| die(format!("{p}: {e}"))).trim().to_owned()
    }
}

/// Open a store, holding its exclusive lock until the process exits: NodusFS's segment writer assumes one process,
/// and `nodusfs gc` must not run while the store is in use.
fn store(dir: &str) -> Arc<nodusfs::store::NodusStore> {
    let lock = nodusfs::gc::lock_store(std::path::Path::new(dir)).unwrap_or_else(|e| die(e));
    std::mem::forget(lock);
    nodusfs::store::NodusStore::open(StoreConfig::new(dir)).unwrap_or_else(|e| die(e))
}

/// `store`, with every joined swarm generation published first, so that its heads are current.
fn published(dir: &str) -> Arc<nodusfs::store::NodusStore> {
    let store = store(dir);
    #[cfg(target_os = "linux")]
    nodusfs::fork::publish_pending(std::path::Path::new(dir), &store).unwrap_or_else(|e| die(e));
    store
}

/// `fork`, `join` and `drop` are short commands many agents run at once, so they wait for the store.
#[cfg(target_os = "linux")]
fn swarm(cmd: &str, a: &Args) {
    use nodusfs::fork;
    let dir = a.req("store");
    let root = std::path::Path::new(&dir);
    if a.rest.is_empty() && cmd != "publish" {
        die(format!("{cmd} needs at least one DIR"));
    }
    let dirs: Vec<PathBuf> = a.rest.iter().map(PathBuf::from).collect();
    let _lock = nodusfs::gc::lock_store_wait(root).unwrap_or_else(|e| die(e));
    let open = || nodusfs::store::NodusStore::open(StoreConfig::new(&dir));
    match cmd {
        "fork" => {
            let layer = a.opts.get("layer").map(|l| LayerId(l.clone()));
            fork::fork(root, &open, &a.req("ns"), layer, owner(a), &dirs).unwrap_or_else(|e| die(e));
        }
        "join" => {
            let out = fork::join(root, &open, &dirs).unwrap_or_else(|e| die(e));
            eprintln!("nodusfs: joined {} forks ({} changes, {} files line-merged)", out.joined.len(), out.changes, out.merged);
            for (d, paths) in &out.conflicts {
                eprintln!("nodusfs: conflict, {} left in place: {paths}", d.display());
            }
            if !out.conflicts.is_empty() {
                std::process::exit(3);
            }
        }
        "publish" => {
            let store = open().unwrap_or_else(|e| die(e));
            for (ns, head) in fork::publish_pending(root, &store).unwrap_or_else(|e| die(e)) {
                println!("{ns} {head}");
            }
        }
        _ => fork::discard(root, &dirs).unwrap_or_else(|e| die(e)),
    }
}

/// `run`: one agent from fork to join. The command's own exit status wins; a conflict exits 3. Either way the
/// changes of a fork that was not joined stay in its directory.
#[cfg(target_os = "linux")]
fn run_agent(argv: &[String]) {
    use nodusfs::fork;
    let split = argv.iter().position(|a| a == "--").unwrap_or_else(|| die("run needs -- CMD..."));
    let (a, cmd) = (parse(&argv[..split], &[]), &argv[split + 1..]);
    let Some(program) = cmd.first() else { die("run needs -- CMD...") };
    // Before anything starts a thread.
    fork::enter_namespace().unwrap_or_else(|e| die(e));
    let dir = a.req("store");
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| die(e));
    let root = std::fs::canonicalize(&dir).unwrap_or_else(|e| die(e));
    let ns = a.opts.get("ns").cloned().unwrap_or_else(|| "main".to_owned());
    let open = || nodusfs::store::NodusStore::open(StoreConfig::new(&dir));
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    let agent = root.join("runs").join(format!("{}-{}", std::process::id(), now.as_nanos()));

    let lock = nodusfs::gc::lock_store_wait(&root).unwrap_or_else(|e| die(e));
    let seeded = root.join("swarms").join(&ns).join("head").exists();
    let layer = a.opts.get("from").filter(|_| !seeded).map(|from| {
        let from = std::fs::canonicalize(from).unwrap_or_else(|e| die(format!("{from}: {e}")));
        if root.starts_with(&from) {
            die("the store cannot be inside the --from directory");
        }
        let store = open().unwrap_or_else(|e| die(e));
        posix::seal_tree(&store, &from).unwrap_or_else(|e| die(e))
    });
    fork::fork(&root, &open, &ns, layer, None, std::slice::from_ref(&agent)).unwrap_or_else(|e| die(e));
    // Other agents fork and join while this one works.
    drop(lock);

    let merged = agent.join("merged");
    let status = std::process::Command::new(program).args(&cmd[1..]).current_dir(&merged).status();
    let status = status.unwrap_or_else(|e| die(format!("{program}: {e}")));
    if !status.success() {
        eprintln!("nodusfs: {program} failed, nothing joined; its changes are in {}", agent.join("upper").display());
        std::process::exit(status.code().unwrap_or(1));
    }
    let _lock = nodusfs::gc::lock_store_wait(&root).unwrap_or_else(|e| die(e));
    let out = fork::join(&root, &open, std::slice::from_ref(&agent)).unwrap_or_else(|e| die(e));
    if let Some((_, paths)) = out.conflicts.first() {
        eprintln!("nodusfs: conflict in {paths}; this agent's changes are in {}", agent.join("upper").display());
        std::process::exit(3);
    }
    eprintln!("nodusfs: joined {} changes ({} files line-merged)", out.changes, out.merged);
}

/// `export`: the namespace as an ordinary directory.
#[cfg(target_os = "linux")]
fn export(a: &Args) {
    let dir = a.req("store");
    let [dest] = &a.rest[..] else { die("usage: nodusfs export --store DIR [--ns NS] DEST") };
    let store = published(&dir);
    let ns = a.opts.get("ns").map_or("main", String::as_str);
    let head = store.swarm_head(ns).unwrap_or_else(|e| die(e));
    let head = head.unwrap_or_else(|| die(format!("namespace {ns} is empty")));
    std::fs::create_dir_all(dest).unwrap_or_else(|e| die(e));
    if std::fs::read_dir(dest).unwrap_or_else(|e| die(e)).next().is_some() {
        die(format!("{dest} is not empty"));
    }
    posix::materialize_layer(&store, &head, std::path::Path::new(dest), &MaterializeOptions::default())
        .unwrap_or_else(|e| die(e));
}

fn owner(a: &Args) -> Option<(u32, u32)> {
    a.opts.get("owner").map(|o| {
        let (u, g) = o.split_once(':').unwrap_or_else(|| die("--owner is UID:GID"));
        (u.parse().unwrap_or_else(|_| die("bad uid")), g.parse().unwrap_or_else(|_| die("bad gid")))
    })
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let Some(cmd) = argv.first() else {
        die("usage: nodusfs seal|materialize|serve|token|pull|push|gc|pin|unpin|pack-seal|pack-wake|pack-serve|pack-bench ...")
    };
    let ours = if cmd == "run" { &argv[..0] } else { &argv[1..] };
    let a = parse(ours, &["skip-existing", "dry-run", "full"]);
    let t = Instant::now();
    match cmd.as_str() {
        "seal" => {
            let [dir, src] = &a.rest[..] else { die("usage: nodusfs seal STORE_DIR SRC_DIR") };
            println!("{}", posix::seal_tree(&store(dir), std::path::Path::new(src)).unwrap_or_else(|e| die(e)));
        }
        "materialize" => {
            let [dir, layer, dest] = &a.rest[..] else { die("usage: nodusfs materialize STORE_DIR LAYER DEST_DIR") };
            std::fs::create_dir_all(dest).unwrap_or_else(|e| die(e));
            let stats = posix::materialize_layer(&store(dir), &LayerId(layer.clone()), std::path::Path::new(dest), &MaterializeOptions::default())
                .unwrap_or_else(|e| die(e));
            eprintln!("nodusfs: wrote {} files in {:.2}s", stats.len(), t.elapsed().as_secs_f64());
        }
        "gc" => {
            let dir = a.req("store");
            let root = std::path::Path::new(&dir);
            let _lock = nodusfs::gc::lock_store(root).unwrap_or_else(|e| die(e));
            let opts = nodusfs::gc::GcOptions {
                keep_heads: a.num("keep-heads", 16) as usize,
                keep_layers: a.opts.get("keep-layers").map(|v| v.split(',').filter(|x| !x.is_empty()).map(|x| LayerId(x.to_owned())).collect()).unwrap_or_default(),
                dry_run: a.flags.iter().any(|f| f == "dry-run"),
            };
            let r = nodusfs::gc::gc(root, &opts).unwrap_or_else(|e| die(e));
            eprintln!(
                "nodusfs: gc{} kept {} layers ({} roots) and {} chunks; deleted {} layers, {} segments, {} loose objects; \
                 rewrote {} segments, dropped {} frames; segments {} -> {} bytes in {:.2}s",
                if opts.dry_run { " (dry run)" } else { "" },
                r.layers_kept, r.roots, r.live_chunks, r.layers_deleted, r.segments_deleted, r.objects_deleted,
                r.segments_rewritten, r.frames_dropped, r.segment_bytes_before, r.segment_bytes_after, t.elapsed().as_secs_f64()
            );
        }
        "pin" | "unpin" => {
            let [layer] = &a.rest[..] else { die("usage: nodusfs pin|unpin --store DIR LAYER") };
            let dir = a.req("store");
            let root = std::path::Path::new(&dir);
            let layer = LayerId(layer.clone());
            let r = if cmd == "pin" { nodusfs::gc::pin(root, &layer) } else { nodusfs::gc::unpin(root, &layer) };
            r.unwrap_or_else(|e| die(e));
        }
        "serve" => {
            let dir = a.req("store");
            let cfg = net::ServerConfig {
                store: published(&dir),
                state_dir: PathBuf::from(&dir).join("net"),
                secret: a.file("secret-file").into_bytes(),
                max_tree_bytes: a.num("max-tree-mib", 8192) << 20,
                max_body_bytes: 1 << 30,
            };
            let listen = a.req("listen");
            eprintln!("nodusfs: serving {dir} on {listen}");
            net::Server::new(cfg).unwrap_or_else(|e| die(e)).serve(&listen).unwrap_or_else(|e| die(e));
        }
        "token" => {
            let perm = match a.req("perm").as_str() {
                "r" => net::Perm::Read,
                "rw" => net::Perm::ReadWrite,
                _ => die("--perm must be r or rw"),
            };
            println!("{}", net::mint(a.file("secret-file").as_bytes(), &a.req("ns"), perm).unwrap_or_else(|e| die(e)));
        }
        "pull" => {
            let owner = owner(&a);
            let opts = net::PullOptions {
                root: PathBuf::from(a.req("root")),
                index: PathBuf::from(a.req("index")),
                materialize: MaterializeOptions {
                    owner,
                    skip_existing: a.flags.iter().any(|f| f == "skip-existing"),
                    jobs: a.num("jobs", 8) as usize,
                    ..MaterializeOptions::default()
                },
                max_bytes: a.num("max-mib", 8192) << 20,
            };
            let r = net::pull(&a.req("url"), &a.file("token-file"), &opts).unwrap_or_else(|e| die(e));
            eprintln!("nodusfs: pulled {} files, {} bytes, layer {} in {:.2}s",
                r.files, r.bytes, r.layer.as_deref().unwrap_or("none"), t.elapsed().as_secs_f64());
        }
        "push" => {
            if a.rest.is_empty() {
                die("push needs at least one PREFIX");
            }
            let opts = net::PushOptions {
                root: PathBuf::from(a.req("root")),
                index: PathBuf::from(a.req("index")),
                prefixes: a.rest.clone(),
                jobs: a.num("jobs", 8) as usize,
                max_upload_bytes: a.num("max-upload-mib", 3072) << 20,
            };
            let r = net::push(&a.req("url"), &a.file("token-file"), &opts).unwrap_or_else(|e| die(e));
            eprintln!("nodusfs: pushed {} upserts, {} deletes, {} new chunks ({} bytes), layer {} in {:.2}s",
                r.upserts, r.deletes, r.uploaded_chunks, r.uploaded_bytes, r.layer.as_deref().unwrap_or("unchanged"),
                t.elapsed().as_secs_f64());
        }
        #[cfg(all(target_os = "linux", feature = "mount"))]
        "mount" => {
            let [mp] = &a.rest[..] else { die("usage: nodusfs mount --store DIR --upper DIR [--layer ID | --ns NS] MOUNTPOINT") };
            let st = published(&a.req("store"));
            let layer = match (a.opts.get("layer"), a.opts.get("ns")) {
                (Some(l), _) => Some(LayerId(l.clone())),
                (None, Some(ns)) => st.swarm_head(ns).unwrap_or_else(|e| die(e)),
                (None, None) => None,
            };
            let commit = nodusfs::mount::Commit {
                layer_out: a.opts.get("layer-out").map(PathBuf::from),
                publish_ns: a.opts.get("publish-ns").cloned(),
            };
            let fs = nodusfs::mount::MountFs::new(st, layer.as_ref(), std::path::Path::new(&a.req("upper")), commit)
                .unwrap_or_else(|e| die(e));
            eprintln!("nodusfs: mounted {} at {mp} in {:.3}s", layer.as_ref().map_or("an empty tree".into(), |l| l.0.clone()), t.elapsed().as_secs_f64());
            nodusfs::mount::mount(fs, std::path::Path::new(mp), a.num("threads", 4) as usize).unwrap_or_else(|e| die(e));
        }
        #[cfg(target_os = "linux")]
        "fork" | "join" | "drop" | "publish" => swarm(cmd, &a),
        #[cfg(target_os = "linux")]
        "run" => run_agent(&argv[1..]),
        #[cfg(target_os = "linux")]
        "export" => export(&a),
        "pack-seal" => run_pack_seal(&a),
        "pack-wake" => run_pack_wake(&a),
        "pack-serve" => run_pack_serve(&a),
        "pack-bench" => run_pack_bench(),
        _ => die(format!("unknown command {cmd}")),
    }
}

fn run_pack_seal(a: &Args) {
    let src = PathBuf::from(a.req("src"));
    let out_arg = PathBuf::from(a.req("out"));
    let hot_mib = a.num("hot-mib", 32) as usize;
    let cfg = HotSlabConfig::new(hot_mib * 1024 * 1024);
    let hot_paths: Vec<String> = a
        .opts
        .get("hot-paths")
        .map(|s| {
            s.split(',')
                .filter(|x| !x.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();

    let tmp_out = if out_arg.is_dir() || out_arg.extension().and_then(|e| e.to_str()) != Some("pack") {
        std::fs::create_dir_all(&out_arg).unwrap_or_else(|e| die(e));
        out_arg.join(format!("sealing-{}.pack", std::process::id()))
    } else {
        out_arg.clone()
    };

    let mut receipt =
        seal_dir_to_sleep_pack(&src, &hot_paths, &cfg, &tmp_out).unwrap_or_else(|e| die(e));
    if tmp_out != out_arg {
        let final_path = out_arg.join(format!("{}.pack", receipt.pack_sha256));
        std::fs::rename(&tmp_out, &final_path).unwrap_or_else(|e| die(e));
        receipt.pack_path = final_path;
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&receipt).unwrap_or_else(|e| die(e))
    );
}

fn run_pack_wake(a: &Args) {
    let dest = PathBuf::from(a.req("dest"));
    let full = a.flags.iter().any(|f| f == "full");
    let known_end = a
        .opts
        .get("hot-slab-end")
        .map(|v| v.parse::<u64>().unwrap_or_else(|_| die("--hot-slab-end must be u64")));
    let t0 = Instant::now();

    if let Some(pack_file) = a.opts.get("pack") {
        let p = std::path::Path::new(pack_file);
        let count = if full {
            hydrate_full_pack_to_dir(p, &dest).unwrap_or_else(|e| die(e))
        } else {
            wake_hot_slab_to_dir(p, known_end, &dest).unwrap_or_else(|e| die(e))
        };
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "mode": if full { "full" } else { "hot_slab" },
                "files_materialized": count,
                "elapsed_ms": elapsed_ms,
            }))
            .unwrap()
        );
        return;
    }

    let sha = a.req("sha");
    let l1 = a
        .opts
        .get("l1")
        .map(PathBuf::from)
        .unwrap_or_else(|| dest.join(".nodus-pack-l1"));
    let l2: Vec<String> = a
        .opts
        .get("l2")
        .map(|s| {
            s.split(',')
                .filter(|x| !x.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let l3 = a.opts.get("l3").cloned();

    let hydrator = TieredPackHydrator::new(&l1, l2, l3).unwrap_or_else(|e| die(e));
    let session = hydrator
        .wake_hot_slab(&sha, known_end)
        .unwrap_or_else(|e| die(e));
    let files = if full {
        std::fs::create_dir_all(&dest).unwrap_or_else(|e| die(e));
        let mut n = 0usize;
        for entry in &session.hot_slab().manifest.entries {
            let bytes = session.read_entry(&entry.path).unwrap_or_else(|e| die(e));
            let out = dest.join(&entry.path);
            if let Some(parent) = out.parent() {
                std::fs::create_dir_all(parent).unwrap_or_else(|e| die(e));
            }
            std::fs::write(&out, &bytes).unwrap_or_else(|e| die(e));
            n += 1;
        }
        n
    } else {
        materialize_hot_slab(session.hot_slab(), &dest).unwrap_or_else(|e| die(e))
    };
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "pack_sha256": sha,
            "wake_tier": session.wake_tier().as_str(),
            "mode": if full { "full" } else { "hot_slab" },
            "files_materialized": files,
            "elapsed_ms": elapsed_ms,
            "stats": session.stats(),
        }))
        .unwrap()
    );
}

fn run_pack_serve(a: &Args) {
    let packs_dir = PathBuf::from(a.req("packs"));
    let listen = a.req("listen");
    let reg = match a.opts.get("heads-file") {
        Some(p) => FencedPackRegistry::open(std::path::Path::new(p)).unwrap_or_else(|e| die(e)),
        None => FencedPackRegistry::open(&packs_dir.join("fenced_heads.json"))
            .unwrap_or_else(|e| die(e)),
    };
    eprintln!("nodusfs: pack-serve {} on {listen}", packs_dir.display());
    PackRangeServer::new(packs_dir, Arc::new(reg))
        .serve(&listen)
        .unwrap_or_else(|e| die(e));
}

fn synth_hot_code_bytes(len: usize, seed: usize) -> Vec<u8> {
    let lines = [
        b"import os, sys, json, torch\n".as_slice(),
        b"from nodus_runtime.checkpoint import restore_working_set\n".as_slice(),
        b"class SandboxSessionState:\n    def __init__(self, epoch: int) -> None:\n".as_slice(),
        b"        self.epoch = epoch\n        self.ready = True\n".as_slice(),
        b"{\"status\":\"active\",\"hot_slab\":true,\"zero_page_strip\":4096}\n".as_slice(),
    ];
    let mut out = Vec::with_capacity(len);
    let mut idx = seed;
    while out.len() < len {
        for step in 0..8 {
            if out.len() >= len {
                break;
            }
            let line = lines[(idx + step) % lines.len()];
            let take = (len - out.len()).min(line.len());
            out.extend_from_slice(&line[..take]);
        }
        if out.len() + 16 <= len {
            let tag = format!("# mod_{idx:010}\n");
            let take = (len - out.len()).min(tag.len());
            out.extend_from_slice(&tag.as_bytes()[..take]);
        }
        idx = idx.wrapping_add(1);
    }
    out
}

fn synth_cold_artifact_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut x = seed | 1;
    while out.len() < len {
        // Mix structured symbol tables and binary weights so zstd level 1 exercises realistic cold data.
        if (out.len() / 512) % 2 == 0 {
            let take = (len - out.len()).min(64);
            out.extend_from_slice(&b"ELF_SYM_nodus_cold_artifact_section_reloc_table_0000000000000000"[..take]);
        } else {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let bytes = x.to_le_bytes();
            let take = (len - out.len()).min(bytes.len());
            out.extend_from_slice(&bytes[..take]);
        }
    }
    out
}

fn run_pack_bench() {
    use std::sync::atomic::Ordering;

    let tmp = std::env::temp_dir().join(format!("nodusfs-pack-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let l2_packs = tmp.join("l2_packs");
    let l3_packs = tmp.join("l3_packs");
    let l1_wake = tmp.join("l1_wake");
    let full_l3_dest = tmp.join("full_l3_unpack");
    std::fs::create_dir_all(&l2_packs).unwrap_or_else(|e| die(e));
    std::fs::create_dir_all(&l3_packs).unwrap_or_else(|e| die(e));

    // Build a 64 MiB synthetic sandbox workspace + memory image:
    // - 24 MiB zero pages (16 MiB sparse memory pages + 8 MiB zeroed heap file)
    // - 20 MiB hot working-set code / venv / state
    // - 20 MiB cold build artifacts
    let mut builder = SleepPackBuilder::new(HotSlabConfig::default());

    // 4096 x 4 KiB = 16 MiB zero memory pages.
    for p in 0..4096u64 {
        builder.add_page(PackPageInput {
            page_idx: p,
            data: [0u8; PAGE_SIZE],
            explicit_hot: true,
        });
    }
    // 8 MiB zeroed heap file -> total 24 MiB zero blocks.
    builder
        .add_entry(PackEntryInput {
            path: "mem/heap_zero.bin".into(),
            data: vec![0u8; 8 * 1024 * 1024],
            explicit_hot: true,
            executable: false,
        })
        .unwrap_or_else(|e| die(e));

    // 20 MiB hot working-set files (80 x 256 KiB explicit_hot code/venv/state files).
    for i in 0..80usize {
        builder
            .add_entry(PackEntryInput {
                path: format!("workspace/venv/pkg_{i:02}.py"),
                data: synth_hot_code_bytes(256 * 1024, i * 17 + 3),
                explicit_hot: true,
                executable: i == 0,
            })
            .unwrap_or_else(|e| die(e));
    }

    // 20 MiB cold build artifacts (20 x 1 MiB cold files).
    for i in 0..20usize {
        builder
            .add_entry(PackEntryInput {
                path: format!("target/release/artifact_{i:02}.bin"),
                data: synth_cold_artifact_bytes(1024 * 1024, 10_000 + i as u64),
                explicit_hot: false,
                executable: false,
            })
            .unwrap_or_else(|e| die(e));
    }

    let t_seal = Instant::now();
    let l2_tmp_pack = l2_packs.join("building.pack");
    let mut receipt = builder
        .write_to_file(&l2_tmp_pack)
        .unwrap_or_else(|e| die(e));
    let seal_ms = t_seal.elapsed().as_secs_f64() * 1000.0;

    let sha = receipt.pack_sha256.clone();
    let l2_pack_file = l2_packs.join(format!("{sha}.pack"));
    std::fs::rename(&l2_tmp_pack, &l2_pack_file).unwrap_or_else(|e| die(e));
    receipt.pack_path = l2_pack_file.clone();
    let l3_pack_file = l3_packs.join(format!("{sha}.pack"));
    std::fs::copy(&l2_pack_file, &l3_pack_file).unwrap_or_else(|e| die(e));

    let l2_reg = Arc::new(
        FencedPackRegistry::open(&tmp.join("l2_heads.json")).unwrap_or_else(|e| die(e)),
    );
    let l3_reg = Arc::new(FencedPackRegistry::new_in_memory());
    let mut l2_srv = PackRangeServer::new(&l2_packs, l2_reg)
        .spawn("127.0.0.1:0")
        .unwrap_or_else(|e| die(e));
    let mut l3_srv = PackRangeServer::new(&l3_packs, l3_reg)
        .spawn("127.0.0.1:0")
        .unwrap_or_else(|e| die(e));

    // Verify monotonic fenced head commit (seq=2 -> 200 OK) and stale worker rejection (seq=1 -> 409 Conflict).
    let mut fence_client = KeepAliveRangeClient::new(&l2_srv.base_url()).unwrap_or_else(|e| die(e));
    fence_client
        .commit_head(
            "bench-sandbox-01",
            &CommitHeadRequest {
                seq: 2,
                lease_id: "lease-epoch-2".into(),
                pack_sha256: sha.clone(),
                hot_slab_end: receipt.hot_slab_end,
            },
        )
        .unwrap_or_else(|e| die(e));
    let stale_rejected = fence_client
        .commit_head(
            "bench-sandbox-01",
            &CommitHeadRequest {
                seq: 1,
                lease_id: "stale-worker-epoch-1".into(),
                pack_sha256: "0".repeat(64),
                hot_slab_end: receipt.hot_slab_end,
            },
        )
        .is_err();

    // 1. Measure L2 HTTP Range Hot-Slab wake latency (single Range GET) + first hot entry & zero-page read.
    let hydrator = TieredPackHydrator::new(
        &l1_wake,
        vec![l2_srv.base_url()],
        Some(l3_srv.base_url()),
    )
    .unwrap_or_else(|e| die(e));

    let t_wake = Instant::now();
    let session = hydrator
        .wake_hot_slab(&sha, Some(receipt.hot_slab_end))
        .unwrap_or_else(|e| die(e));
    let hot_entry = session
        .read_entry("workspace/venv/pkg_00.py")
        .unwrap_or_else(|e| die(e));
    let zero_page = session.read_page(0).unwrap_or_else(|e| die(e));
    let l2_hot_slab_wake_ms = t_wake.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(hot_entry.len(), 256 * 1024);
    assert_eq!(zero_page, [0u8; PAGE_SIZE]);

    // 2. Measure lazy on-demand cold chunk Range fetch from L2.
    let t_cold_l2 = Instant::now();
    let cold_0 = session
        .read_entry("target/release/artifact_00.bin")
        .unwrap_or_else(|e| die(e));
    let lazy_cold_l2_fetch_ms = t_cold_l2.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(cold_0.len(), 1024 * 1024);

    // 3. Drop L2 server and measure transparent L2 -> L3 failover for an uncached cold artifact.
    let l2_range_gets_total = l2_srv.server().metrics.range_gets.load(Ordering::Relaxed);
    let l2_conflict_count = l2_srv
        .server()
        .metrics
        .fenced_commits_conflict
        .load(Ordering::Relaxed);
    l2_srv.shutdown();

    let t_failover = Instant::now();
    let cold_19 = session
        .read_entry("target/release/artifact_19.bin")
        .unwrap_or_else(|e| die(e));
    let l2_to_l3_failover_cold_fetch_ms = t_failover.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(cold_19.len(), 1024 * 1024);

    // 4. Measure baseline full L3 download + full 64 MiB unpack to disk.
    let mut l3_client = KeepAliveRangeClient::new(&l3_srv.base_url()).unwrap_or_else(|e| die(e));
    let t_full_l3 = Instant::now();
    let full_resp = l3_client
        .request("GET", &format!("/packs/{sha}.pack"), &[], &[])
        .unwrap_or_else(|e| die(e));
    assert_eq!(full_resp.status, 200);
    let downloaded_pack = tmp.join("l3_full_download.pack");
    std::fs::write(&downloaded_pack, &full_resp.body).unwrap_or_else(|e| die(e));
    let unpacked_files =
        hydrate_full_pack_to_dir(&downloaded_pack, &full_l3_dest).unwrap_or_else(|e| die(e));
    let full_l3_unpack_ms = t_full_l3.elapsed().as_secs_f64() * 1000.0;

    let session_stats = session.stats();
    l3_srv.shutdown();
    let _ = std::fs::remove_dir_all(&tmp);

    let compression_ratio = (receipt.logical_bytes as f64) / (receipt.total_pack_bytes as f64);
    let speedup_x = full_l3_unpack_ms / l2_hot_slab_wake_ms.max(0.001);

    let summary = serde_json::json!({
        "pack_sha256": sha,
        "logical_bytes": receipt.logical_bytes,
        "zero_page_stripped_bytes": receipt.zero_stripped_bytes,
        "hot_payload_uncompressed_bytes": receipt.hot_payload_bytes,
        "cold_payload_uncompressed_bytes": receipt.cold_payload_bytes,
        "hot_slab_compressed_end_bytes": receipt.hot_slab_end,
        "total_pack_bytes": receipt.total_pack_bytes,
        "compression_ratio": (compression_ratio * 100.0).round() / 100.0,
        "cold_chunk_count": receipt.cold_chunk_count,
        "seal_latency_ms": (seal_ms * 1000.0).round() / 1000.0,
        "l2_hot_slab_wake_ms": (l2_hot_slab_wake_ms * 1000.0).round() / 1000.0,
        "l2_wake_http_range_gets": session_stats.wake_http_range_gets,
        "full_l3_unpack_ms": (full_l3_unpack_ms * 1000.0).round() / 1000.0,
        "full_l3_unpacked_files": unpacked_files,
        "wake_speedup_vs_full_l3_x": (speedup_x * 100.0).round() / 100.0,
        "lazy_cold_l2_range_fetch_ms": (lazy_cold_l2_fetch_ms * 1000.0).round() / 1000.0,
        "l2_to_l3_failover_cold_fetch_ms": (l2_to_l3_failover_cold_fetch_ms * 1000.0).round() / 1000.0,
        "l2_total_range_gets_before_drop": l2_range_gets_total,
        "l2_failovers_recorded": session_stats.l2_failovers,
        "l3_cold_fetches_recorded": session_stats.l3_cold_fetches,
        "stale_seq_409_conflict_rejected": stale_rejected && l2_conflict_count == 1,
    });
    println!("{}", serde_json::to_string_pretty(&summary).unwrap());
}
