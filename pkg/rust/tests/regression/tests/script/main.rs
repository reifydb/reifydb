// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod embedded;
mod grpc;
mod http;
mod ws;

use reifydb_testing_core::each_path::{self, Group};

const SCRIPTS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/scripts");

fn main() {
	each_path::main(&[
		Group {
			module: "embedded",
			dir: SCRIPTS,
			run: embedded::test_embedded,
		},
		Group {
			module: "grpc",
			dir: SCRIPTS,
			run: grpc::test_grpc,
		},
		Group {
			module: "http",
			dir: SCRIPTS,
			run: http::test_http,
		},
		Group {
			module: "ws",
			dir: SCRIPTS,
			run: ws::test_ws,
		},
	])
}
