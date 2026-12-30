// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use std::{error::Error, fmt::Write, path::Path};

use db_embedded::memory;
use reifydb::{Database, EmbeddedRuntimeConfig, Params, embedded as db_embedded};
use reifydb_testing::{testscript, testscript::command::Command};

pub struct Runner {
	instance: Database,
}

impl Runner {
	pub fn new() -> Self {
		Self {
			instance: memory()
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
			"admin" => {
				let query = command.args.iter().map(|a| a.value.as_str()).collect::<Vec<_>>().join(" ");

				println!("admin: {query}");

				for result_set in self.instance.admin_as_root(query.as_str(), Params::None)? {
					writeln!(output, "{}", result_set)?;
				}
			}
			"command" => {
				let query = command.args.iter().map(|a| a.value.as_str()).collect::<Vec<_>>().join(" ");

				println!("command: {query}");

				for result_set in self.instance.command_as_root(query.as_str(), Params::None)? {
					writeln!(output, "{}", result_set)?;
				}
			}
			"query" => {
				let query = command.args.iter().map(|a| a.value.as_str()).collect::<Vec<_>>().join(" ");

				println!("query: {query}");

				for result_set in self.instance.query_as_root(query.as_str(), Params::None)? {
					writeln!(output, "{}", result_set)?;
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

fn test_embedded(path: &Path) {
	testscript::runner::run_path(&mut Runner::new(), path).expect("test failed")
}

use reifydb_testing_core::each_path::{self, Group};

fn main() {
	each_path::main(&[Group {
		module: "embedded",
		dir: concat!(env!("CARGO_MANIFEST_DIR"), "/tests/scripts"),
		run: test_embedded,
	}])
}
