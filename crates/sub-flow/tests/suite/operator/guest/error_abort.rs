// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{env, ffi::OsStr};

use reifydb_sdk::flow::operator::NostateMount;
use reifydb_testing::{
	crash::run_aborting,
	sdk::operator::change::{trigger, trigger_layout},
};

use super::Harness;
use crate::operator::common::ErroringOperator;

const CHILD_ENV: &str = "REIFYDB_OPERATOR_ERROR_ABORT_GUEST_CHILD";
const CHILD_TEST: &str = "operator::guest::error_abort::apply_error_aborts";

#[test]
fn apply_error_aborts() {
	// An `Err` from a guest operator's apply must abort, never propagate as a Result; forked because abort kills
	// the process.
	if env::var(CHILD_ENV).is_ok() {
		let mut harness = Harness::<NostateMount<ErroringOperator>>::builder()
			.with_input_layout(trigger_layout().expect("the input layout builds"))
			.build()
			.expect("harness build");
		let _ = harness.apply(trigger());
		eprintln!("guest apply returned instead of aborting");
		return;
	}

	let output = run_aborting(CHILD_TEST, &[(CHILD_ENV, OsStr::new("1"))]);

	assert!(
		!output.status.success(),
		"child should have aborted; stdout={:?} stderr={:?}",
		String::from_utf8_lossy(&output.stdout),
		String::from_utf8_lossy(&output.stderr),
	);
}
