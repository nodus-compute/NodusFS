// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! `nodusfsd` — the NodusFS service seam: serves the store over a UDS with
//! the line-JSON protocol from `docs/nodusfs.md` §4/§7.
//!
//!   nodusfsd <socket-path> <state-root>

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (socket, root) = match (args.get(1), args.get(2)) {
        (Some(s), Some(r)) => (std::path::PathBuf::from(s), std::path::PathBuf::from(r)),
        _ => {
            eprintln!("usage: nodusfsd <socket-path> <state-root>");
            std::process::exit(64);
        }
    };
    let cfg = nodusfs::StoreConfig::new(root);
    let server = match nodusfs::svc::NodusFsServer::new(cfg) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("nodusfsd: store open failed: {e}");
            std::process::exit(1);
        }
    };
    if let Err(e) = server.serve(&socket) {
        eprintln!("nodusfsd: serve failed: {e}");
        std::process::exit(1);
    }
}
