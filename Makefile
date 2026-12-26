PY_PROTO_OUT := python/src/waymark/proto

.PHONY: all build-proto clean lint lint-verify lint-extended lint-extended-verify python-lint python-lint-verify rust-lint rust-lint-verify rust-lint-extended rust-lint-extended-verify coverage python-coverage rust-coverage python-compiler-snapshots-update benchmark benchmark-console benchmark-console-run benchmark-trace

all: build-proto

.PHONY: verify-recovery

# Uses the backend's disposable Postgres test database (tables are truncated).
verify-recovery:
	rustfmt --edition 2024 --check crates/lib/backend-postgres/proofs/recovery.rs
	WAYMARK_VERIFY_RECOVERY=1 cargo test -p waymark-backend-postgres --lib recovery::recovery_protocol -- --exact --nocapture
	cargo kani -p waymark-vm-driver --lib --output-format terse
	cargo kani -p waymark-vm-runtime-core --tests --output-format terse

.PHONY: js-deps webapp-build webapp-dev js-lint js-lint-verify

js-deps: node_modules/.package-lock.json

node_modules/.package-lock.json: package-lock.json
	npm ci
	touch $@

webapp-build: js-deps
	npm run build --workspace waymark-webapp

webapp-dev: js-deps
	npm run dev --workspace waymark-webapp

js-lint: js-deps
	npm run lint:fix

js-lint-verify: js-deps
	npm run lint

build-proto:
	@mkdir -p $(PY_PROTO_OUT)
	@touch python/src/waymark/proto/__init__.py
	cd python && uv run python -m grpc_tools.protoc \
		--proto_path=../proto \
		--plugin=protoc-gen-mypy="$$(uv run which protoc-gen-mypy)" \
		--plugin=protoc-gen-mypy_grpc="$$(uv run which protoc-gen-mypy_grpc)" \
		--python_out=../$(PY_PROTO_OUT) \
		--grpc_python_out=../$(PY_PROTO_OUT) \
		--mypy_out=../$(PY_PROTO_OUT) \
		--mypy_grpc_out=../$(PY_PROTO_OUT) \
		../proto/messages.proto ../proto/ast.proto ../proto/python_value.proto
	cd python && uv run python ../scripts/fix_proto_imports.py
	$(MAKE) lint

clean:
	rm -rf target
	rm -rf $(PY_PROTO_OUT)

lint: python-lint js-lint rust-lint

lint-verify: python-lint-verify js-lint-verify rust-lint-verify

python-lint:
	cd python && uv run ruff format .
	cd python && uv run ruff check . --fix
	cd python && uv run ty check . --exclude src/waymark/proto/messages_pb2_grpc.py --extra-search-path src
	cd scripts && uv run ruff format .
	cd scripts && uv run ruff check . --fix
	cd scripts && uv run ty check .

python-lint-verify:
	cd python && uv run ruff format --check .
	cd python && uv run ruff check .
	cd python && uv run ty check . --exclude src/waymark/proto/messages_pb2_grpc.py --extra-search-path src
	cd scripts && uv run ruff format --check .
	cd scripts && uv run ruff check .
	cd scripts && uv run ty check .

rust-lint-base: js-deps
	cargo fmt
	cargo clippy --all-targets --all-features -- -D warnings

rust-lint-base-verify: js-deps
	cargo fmt -- --check
	cargo clippy --all-targets --all-features -- -D warnings

lint-extended: lint rust-lint-extended

lint-extended-verify: lint-verify rust-lint-extended-verify

rust-lint: rust-lint-base
	taplo fmt
	cargo shear
	typos
	cargo deny check

rust-lint-verify: rust-lint-base-verify
	taplo fmt --check
	cargo shear
	typos
	cargo deny check

# The rustdoc pass excludes waymark-vm-compiler-for-ast-old: rustdoc's auto-trait
# synthesis for FunctionEmitter<Spec> crashes the compiler (a rustc ICE, still
# present on 1.100).
#
# cargo hack's --no-dev-deps removes the dev-dependencies from every Cargo.toml
# while it runs, so the manifest of a Rust-code migration no longer matches its
# crate capture; the clippy pass builds those edited manifests with the
# mismatch allowed, while every other build checks the capture.
rust-lint-extended: js-deps
	WAYMARK_MIGRATIONS_ALLOW_SOURCE_CHECKSUMS_MISMATCH=true cargo hack clippy --feature-powerset --no-dev-deps --lib --workspace --exclude waymark-benchmark --exclude waymark-boot-singleton --exclude waymark-bridge --exclude waymark-executor --exclude waymark-integration-test --exclude waymark-migrate --exclude waymark-smoke --exclude waymark-soak-harness --exclude waymark-vm-cli -- -D warnings
	RUSTDOCFLAGS="-D warnings --cfg tokio_unstable" cargo doc --workspace --no-deps --all-features --exclude waymark-vm-compiler-for-ast-old

rust-lint-extended-verify: js-deps
	WAYMARK_MIGRATIONS_ALLOW_SOURCE_CHECKSUMS_MISMATCH=true cargo hack clippy --feature-powerset --no-dev-deps --lib --workspace --exclude waymark-benchmark --exclude waymark-boot-singleton --exclude waymark-bridge --exclude waymark-executor --exclude waymark-integration-test --exclude waymark-migrate --exclude waymark-smoke --exclude waymark-soak-harness --exclude waymark-vm-cli -- -D warnings
	RUSTDOCFLAGS="-D warnings --cfg tokio_unstable" cargo doc --workspace --no-deps --all-features --exclude waymark-vm-compiler-for-ast-old

# Coverage targets
coverage: python-coverage rust-coverage

python-coverage:
	cd python && uv run pytest tests --cov=waymark --cov-report=term-missing --cov-report=xml:coverage.xml --cov-report=html:htmlcov

# All features, like the lint gates: a gated test runs even when no member
# asks for its feature.
rust-coverage: js-deps
	cargo llvm-cov clean --workspace
	cargo llvm-cov --all-features --no-report
	cargo llvm-cov report --lcov --output-path target/rust-coverage.lcov
	cargo llvm-cov report --html --output-dir target/rust-htmlcov

# Rewrite the Python compiler's snapshots (the fixture list, AST and
# bytecode of the Python fixtures under `python/tests`, snapshotted by
# `compile_python_tests` in `waymark-vm-compiler-for-ast-old`'s
# `tests/python.rs`, the only `python` test target in the workspace) in
# place with what the test produces now; review the diff before
# committing. insta reads `INSTA_UPDATE` itself, so `cargo-insta` is not
# needed. The whole workspace is selected so features unify as in a full
# build and the artifacts are shared with it (`-p` would be ignored next
# to `--workspace` anyway); the target and test-name filters pin the one
# test.
python-compiler-snapshots-update:
	INSTA_UPDATE=always cargo test --all-features --workspace --test python -- --exact compile_python_tests

BENCH_ARGS ?= --count 1000
BENCH_TRACE ?= target/benchmark-trace.json
BENCH_TRACE_PREFIX ?= $(BENCH_TRACE:.json=)
BENCH_TRACE_TOP ?= 30
BENCH_CONSOLE_BIND ?= 127.0.0.1:6669
BENCH_CONSOLE_ARGS ?= --observe
BENCH_CONSOLE_RUSTFLAGS ?= --cfg tokio_unstable --cfg waymark_observability_tokio_console
BENCH_RUSTFLAGS ?= --cfg waymark_observability_chrome_trace
BENCH_CONCURRENCY_SWEEP ?= 25 100 250 1000
BENCH_RELEASE ?= 0
BENCH_PROFILE_FLAG := $(if $(filter 1 true yes,$(BENCH_RELEASE)),--release,)
BENCH_BIN := target/$(if $(filter 1 true yes,$(BENCH_RELEASE)),release,debug)/waymark-benchmark
benchmark: benchmark-trace

benchmark-console:
	tmux has-session -t waymark-benchmark 2>/dev/null && tmux kill-session -t waymark-benchmark || true
	tmux new-session -d -s waymark-benchmark 'bash -lc "make benchmark-console-run; exec $$SHELL"'
	tmux split-window -h -t waymark-benchmark 'bash -lc "TOKIO_CONSOLE_BIND=$(BENCH_CONSOLE_BIND) tokio-console || { echo \"tokio-console not found (run: cargo install tokio-console)\"; exec $$SHELL; }"'
	tmux select-layout -t waymark-benchmark even-horizontal
	tmux select-pane -t waymark-benchmark:0.0
	tmux attach -t waymark-benchmark

benchmark-console-run:
	TOKIO_CONSOLE_BIND="$(BENCH_CONSOLE_BIND)" RUSTFLAGS="$(BENCH_CONSOLE_RUSTFLAGS)" cargo build $(BENCH_PROFILE_FLAG) --bin waymark-benchmark
	TOKIO_CONSOLE_BIND="$(BENCH_CONSOLE_BIND)" RUSTFLAGS="$(BENCH_CONSOLE_RUSTFLAGS)" $(BENCH_BIN) $(BENCH_CONSOLE_ARGS) $(BENCH_ARGS)

benchmark-trace:
	RUSTFLAGS="$(BENCH_RUSTFLAGS)" cargo build $(BENCH_PROFILE_FLAG) --bin waymark-benchmark
	@for max in $(BENCH_CONCURRENCY_SWEEP); do \
		trace_file="$(BENCH_TRACE_PREFIX)-$${max}.json"; \
		echo "=== BENCH: max_concurrent_instances=$${max} ==="; \
		WAYMARK_MAX_CONCURRENT_INSTANCES=$${max} $(BENCH_BIN) --trace $$trace_file $(BENCH_ARGS); \
		uv run python scripts/parse_chrome_trace.py $$trace_file --top $(BENCH_TRACE_TOP); \
	done
