// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use std::{error::Error, fmt::Write, path::Path, sync::Arc};

use reifydb::{Database, EmbeddedRuntimeConfig, Params, embedded as db_embedded};
use reifydb_testing_core::{testscript, testscript::command::Command};
use tokio::runtime::Runtime;

pub struct Runner {
	instance: Database,
}

impl Runner {
	pub fn new() -> Self {
		Self {
			instance: db_embedded::memory()
				.with_runtime_config(EmbeddedRuntimeConfig::default().seeded(0))
				.build()
				.unwrap(),
		}
	}
}

impl Default for Runner {
	fn default() -> Self {
		Self::new()
	}
}

impl testscript::runner::Runner for Runner {
	fn run(&mut self, command: &Command) -> Result<String, Box<dyn Error>> {
		let mut output = String::new();
		match command.name.as_str() {
			"query" => {
				let rql = command.args.iter().map(|a| a.value.as_str()).collect::<Vec<_>>().join(" ");
				for result_set in self.instance.query_as_root(rql.as_str(), Params::None)? {
					writeln!(output, "{}", result_set).unwrap();
				}
			}
			"admin" => {
				let rql = command.args.iter().map(|a| a.value.as_str()).collect::<Vec<_>>().join(" ");
				for result_set in self.instance.admin_as_root(rql.as_str(), Params::None)? {
					writeln!(output, "{}", result_set).unwrap();
				}
			}
			name => {
				return Err(format!("invalid command {name}").into());
			}
		}
		Ok(output)
	}

	fn start_script(&mut self) -> Result<(), Box<dyn Error>> {
		Ok(())
	}

	fn end_script(&mut self) -> Result<(), Box<dyn Error>> {
		self.instance.stop()?;
		Ok(())
	}
}

fn test_script(path: &Path) {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	testscript::runner::run_path(&mut Runner::new(), path).expect("test failed")
}

use reifydb_testing_core::each_path::{self, Group};

fn main() {
	each_path::main(&[Group {
		module: "scripts",
		dir: concat!(env!("CARGO_MANIFEST_DIR"), "/tests/scripts"),
		run: test_script,
	}])
}
