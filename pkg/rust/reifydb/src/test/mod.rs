// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fs::read_to_string, path::Path};

use reifydb_codec::result_set::{ResultSet, cell_text};
use reifydb_value::{error::ValueError, params::Params, value::Value};

#[cfg(feature = "sub_flow")]
use crate::WithSubsystem;
use crate::embedded;

/// Runs the file content as-is via `admin_as_root` against a fresh in-memory database; a statement
/// error, or `RUN TESTS` reporting failures, comes back as `Err`.
pub fn run_test_file(path: impl AsRef<Path>) -> Result<(), String> {
	let content = read_to_string(path.as_ref()).map_err(|e| format!("failed to read file: {}", e))?;
	run_test_str(&content)
}

/// Run RQL test content against a fresh in-memory database.
pub fn run_test_str(content: &str) -> Result<(), String> {
	let builder = embedded::memory();
	#[cfg(feature = "sub_flow")]
	let builder = builder.with_flow(|flow| flow);
	let mut db = builder.build().map_err(|e| format!("failed to create database: {}", e))?;

	let result = db.admin_as_root(content, Params::None);

	let stopped = db.stop().map_err(|e| format!("stop failed: {}", e));
	script_outcome(result)?;
	stopped
}

fn script_outcome(result: Result<Vec<ResultSet>, ValueError>) -> Result<(), String> {
	match result {
		Ok(result_sets) => {
			if let Some(result_set) = result_sets.last() {
				let column = |name: &str| {
					result_set.column(name).map(|values| values.collect::<Vec<Value>>())
				};
				let outcome_column = column("outcome");
				let name_column = column("name");
				let ns_column = column("namespace");
				let msg_column = column("message");

				if let Some(outcome_col) = outcome_column {
					let row_count = outcome_col.len();
					let mut failures = Vec::new();

					for i in 0..row_count {
						let outcome = outcome_col[i].clone();
						if matches!(&outcome, Value::Utf8(s) if s == "fail" || s == "error") {
							let prefix = match &outcome {
								Value::Utf8(s) if s == "fail" => "FAIL",
								_ => "ERROR",
							};
							let ns = ns_column
								.as_ref()
								.map(|col| cell_text(&col[i]))
								.unwrap_or_default();
							let name = name_column
								.as_ref()
								.map(|col| cell_text(&col[i]))
								.unwrap_or_default();
							let msg = msg_column
								.as_ref()
								.map(|col| cell_text(&col[i]))
								.unwrap_or_default();
							failures.push(format!("{} {}::{}: {}", prefix, ns, name, msg));
						}
					}

					if !failures.is_empty() {
						let failed = failures.len();
						let summary = failures.join("\n  ");
						return Err(format!(
							"{} of {} test(s) failed:\n  {}",
							failed, row_count, summary
						));
					}
				}
			}
			Ok(())
		}
		Err(e) => Err(format!("{}", e)),
	}
}
