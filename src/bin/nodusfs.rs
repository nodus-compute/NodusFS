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
//!   nodusfs gc --store DIR [--keep-heads 16] [--keep-layers ID,ID...] [--dry-run]
//!                                                 reclaim layers and chunks no head, recent head or pin uses
//!   nodusfs pin|unpin --store DIR LAYER             keep a layer (and its chunks) through gc
//!   nodusfs push --url URL --token-file FILE --root DIR --index FILE [--jobs N] [--max-upload-mib N] PREFIX...

use nodusfs::net;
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

/// `fork`, `join` and `drop` are short commands many agents run at once, so they wait for the store.
#[cfg(target_os = "linux")]
fn swarm(cmd: &str, a: &Args) {
    use nodusfs::fork;
    let dir = a.req("store");
    let root = std::path::Path::new(&dir);
    if a.rest.is_empty() {
        die(format!("{cmd} needs at least one DIR"));
    }
    let dirs: Vec<PathBuf> = a.rest.iter().map(PathBuf::from).collect();
    let _lock = nodusfs::gc::lock_store_wait(root).unwrap_or_else(|e| die(e));
    let open = || nodusfs::store::NodusStore::open(StoreConfig::new(&dir)).unwrap_or_else(|e| die(e));
    match cmd {
        "fork" => {
            let ns = a.req("ns");
            let owner = owner(a);
            // The usual fork finds its trees written already and never opens the store.
            let head = std::fs::read_to_string(root.join("swarms").join(&ns).join("head")).ok();
            let head = head.map(|h| LayerId(h.trim().to_owned()));
            let wanted = a.opts.get("layer").map(|l| LayerId(l.clone())).or_else(|| head.clone());
            let ready = wanted.as_ref().filter(|_| head.is_some()).and_then(|l| Some((l.clone(), fork::lowers(root, l, owner)?)));
            let (layer, lower) = ready.unwrap_or_else(|| {
                let st = open();
                let head = st.swarm_head(&ns).unwrap_or_else(|e| die(e));
                let layer = wanted.clone().or_else(|| head.clone());
                let layer = layer.unwrap_or_else(|| die(format!("namespace {ns} is empty: pass --layer")));
                if head.is_none() {
                    let m = st.manifest_for(&layer).unwrap_or_else(|e| die(e));
                    st.swarm_commit(&ns, (*m).clone(), None).unwrap_or_else(|e| die(e));
                }
                let lower = fork::tree_for(&st, root, &layer, owner).unwrap_or_else(|e| die(e));
                (layer, lower)
            });
            fork::mount_forks(root, &layer, &ns, &lower, &dirs, owner).unwrap_or_else(|e| die(e));
        }
        "join" => {
            let out = fork::join(&open(), root, &dirs).unwrap_or_else(|e| die(e));
            eprintln!("nodusfs: joined {} forks ({} changes)", out.joined.len(), out.changes);
            for (d, paths) in &out.conflicts {
                eprintln!("nodusfs: conflict, {} left in place: {paths}", d.display());
            }
            if !out.conflicts.is_empty() {
                std::process::exit(3);
            }
        }
        _ => fork::discard(root, &dirs).unwrap_or_else(|e| die(e)),
    }
}

fn owner(a: &Args) -> Option<(u32, u32)> {
    a.opts.get("owner").map(|o| {
        let (u, g) = o.split_once(':').unwrap_or_else(|| die("--owner is UID:GID"));
        (u.parse().unwrap_or_else(|_| die("bad uid")), g.parse().unwrap_or_else(|_| die("bad gid")))
    })
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let Some(cmd) = argv.first() else { die("usage: nodusfs seal|materialize|serve|token|pull|push|gc|pin|unpin ...") };
    let a = parse(&argv[1..], &["skip-existing", "dry-run"]);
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
                store: store(&dir),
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
            let st = store(&a.req("store"));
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
        "fork" | "join" | "drop" => swarm(cmd, &a),
        _ => die(format!("unknown command {cmd}")),
    }
}
