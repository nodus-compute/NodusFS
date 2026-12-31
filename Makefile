# The gate is `make verify`. CI runs it (.github/workflows/ci.yml); `make hooks`
# also runs it before each push.

verify:
	cargo clippy --all-targets -- -D warnings
	# The E4 crash test spawns target/debug/nodusfs-eval, which cargo test does not build.
	cargo build --bins
	cargo test

bench:
	cargo build --release --bin nodusfs-bench
	target/release/nodusfs-bench --quick --out bench/results/nodusfs.json

bench-full:
	cargo build --release --bin nodusfs-bench
	target/release/nodusfs-bench --out bench/results/nodusfs.json

eval:
	cargo build --release --bin nodusfs-eval
	target/release/nodusfs-eval --full --out bench/results/eval.json --report-out bench/results/eval-report.md

eval-smoke:
	cargo build --release --bin nodusfs-eval
	target/release/nodusfs-eval --smoke --out bench/results/eval-smoke.json --report-out bench/results/eval-smoke-report.md

eval-report:
	cargo build --release --bin nodusfs-eval
	target/release/nodusfs-eval --report-only bench/results/eval.json --report-out bench/results/eval-report.md

hooks:
	git config core.hooksPath .githooks
	@echo "pre-push hook installed: every push from this clone runs make verify first"

.PHONY: verify bench bench-full eval eval-smoke eval-report hooks gc-eval

gc-eval:
	cargo test gc_eval -- --nocapture
