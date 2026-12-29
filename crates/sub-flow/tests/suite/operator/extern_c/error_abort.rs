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

const CHILD_ENV: &str = "REIFYDB_OPERATOR_ERROR_ABORT_EXTERN_C_CHILD";
const CHILD_TEST: &str = "operator::extern_c::error_abort::apply_error_aborts";

#[test]
fn apply_error_aborts() {
	// The guest error must cross the real C functions before the operator aborts on it, never a stand-in.
	if env::var(CHILD_ENV).is_ok() {
		let mut harness = Harness::<NostateMount<ErroringOperator>>::builder()
			.with_input_layout(trigger_layout().expect("the input layout builds"))
			.build()
			.expect("harness build");
		let _ = harness.apply(trigger());
		eprintln!("extern-C apply returned instead of aborting");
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
