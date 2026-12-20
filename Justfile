set shell := ["bash", "-cu"]

export PGRX_HOME := env_var_or_default("PGRX_HOME", justfile_directory() / ".pgrx")
export CARGO_BUILD_JOBS := env_var_or_default("CARGO_BUILD_JOBS", "2")
pg_config := PGRX_HOME / "pg19/bin/pg_config"

default:
    @just --list

init:
    #!/usr/bin/env bash
    set -euo pipefail
    src="{{justfile_directory()}}/postgres"
    build="$PGRX_HOME/build/pg19"
    mkdir -p "$build"
    cd "$build"
    "$src/configure" --prefix="$PGRX_HOME/pg19" \
        --enable-wal-storage-manager --enable-cassert --enable-depend \
        --enable-tap-tests --without-icu --without-readline
    make -j "$CARGO_BUILD_JOBS"
    make install
    cargo pgrx init --pg19 "{{pg_config}}"

install:
    cargo pgrx install --package pg_wspd --pg-config "{{pg_config}}" --cargo=--locked

test: install
    PATH="$PGRX_HOME/pg19/bin:$PATH" \
    PG_REGRESS="$PGRX_HOME/build/pg19/src/test/regress/pg_regress" \
    TESTDATADIR="$PGRX_HOME/tmp_check" \
    TESTLOGDIR="$PGRX_HOME/tmp_check/log" \
    prove -I postgres/src/test/perl crates/core/t/*.pl
    PATH="$PGRX_HOME/pg19/bin:$PATH" cargo test --locked -p pg_wspd_io --test service postgres:: -- --ignored

provider-test:
    make -s -j "$CARGO_BUILD_JOBS" -C "$PGRX_HOME/build/pg19/src/test/modules/test_wal_storage" check
    make -s -j "$CARGO_BUILD_JOBS" -C "$PGRX_HOME/build/pg19/src/test/recovery" check PROVE_TESTS=t/062_wal_storage.pl

recovery-test:
    make -s -j "$CARGO_BUILD_JOBS" -C "$PGRX_HOME/build/pg19/contrib/pg_walinspect" install
    cargo build --locked -p pg_wspd --features recovery-test
    PATH="$PGRX_HOME/pg19/bin:$PATH" cargo test --locked -p pg_wspd_io --features fault-injection --test service external::recovery:: -- --ignored

storage-test:
    cargo test --locked -p pg_wspd_storage

storage-pg-test:
    PATH="$PGRX_HOME/pg19/bin:$PATH" cargo test --locked -p pg_wspd_storage --test pg_waldump -- --ignored

ipc-test:
    cargo test --locked -p pg_wspd_protocol -p pg_wspd_io

bench-build:
    cargo build --locked -p pg_wspd_bench -p pg_wspd_io -p pg_wspd --features pg_wspd/recovery-test

bench-test:
    cargo test --locked -p pg_wspd_bench

bench-smoke: bench-build
    target/debug/pg_wspd_bench smoke --pg-bin "$PGRX_HOME/pg19/bin"

bench-init:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "$PGRX_HOME/build/bench"
    cd "$PGRX_HOME/build/bench"
    CFLAGS=-O2 "{{justfile_directory()}}/postgres/configure" --prefix="$PGRX_HOME/bench" \
        --enable-wal-storage-manager --enable-depend --without-icu --without-readline
    make -s -j "$CARGO_BUILD_JOBS"
    make -s install

bench-release-build:
    PGRX_PG_CONFIG_PATH="$PGRX_HOME/bench/bin/pg_config" \
    cargo build --release --locked -p pg_wspd_bench -p pg_wspd_io -p pg_wspd --features pg_wspd/recovery-test

bench-compare: bench-release-build
    target/release/pg_wspd_bench compare --pg-bin "$PGRX_HOME/bench/bin"

bench-diagnose:
    PGRX_PG_CONFIG_PATH="$PGRX_HOME/bench/bin/pg_config" \
    cargo build --release --locked -p pg_wspd_bench -p pg_wspd_io -p pg_wspd --features pg_wspd/recovery-test,pg_wspd_io/telemetry
    target/release/pg_wspd_bench diagnose --pg-bin "$PGRX_HOME/bench/bin"

check:
    cargo fmt --check
    cargo clippy --workspace --locked --all-targets -- -D warnings
    just bench-test
    just storage-test
    just storage-pg-test
    just ipc-test
    just provider-test
    just test
    just recovery-test
