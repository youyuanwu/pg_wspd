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

check:
    cargo fmt --check
    cargo clippy --workspace --locked --all-targets -- -D warnings
    just storage-test
    just storage-pg-test
    just ipc-test
    just provider-test
    just test
    just recovery-test
