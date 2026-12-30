// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod cli;

use clap::Parser;
use reifydb::{WithSubsystem, server, system};
use reifydb_canvas::{configs, migration_path, routines, seed};

use crate::cli::RunArgs;

fn main() {
	system::raise_fd_limit();
	let args = RunArgs::parse();
	let ws_bind = args.ws_bind.clone();
	let mut db = server::memory()
		.with_ws(move |ws| ws.bind_addr(ws_bind))
		.with_flow(|flow| flow)
		.with_routines(routines)
		.with_configs(configs())
		.with_migrations(migration_path())
		.build()
		.expect("failed to build reifydb database");
	seed(&db).expect("seed failed");
	db.start_and_await_signal().expect("database shutdown failed");
}
