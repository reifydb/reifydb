// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// An operator that receives a diff kind it did not declare must abort. Not twinned per backend
// because the check runs in the shared dispatch wrapper; forked because abort kills the process.

use std::{env, process::Command};

use reifydb_flow_async::operator::guard::enforce_apply_capabilities;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff, Diffs},
		flow::OperatorCapability,
	},
};
use reifydb_testing::flow::rows::{layout_of, rows_of};
use reifydb_value::value::datetime::DateTime;

const CHILD_ENV: &str = "REIFYDB_CAPABILITY_ABORT_CHILD";
const CHILD_TEST_NAME: &str = "operator::capability_abort::aborts_when_operator_receives_undeclared_diff_kind";

#[test]
fn aborts_when_operator_receives_undeclared_diff_kind() {
	if env::var(CHILD_ENV).is_ok() {
		run_child();
		return;
	}

	let exe = env::current_exe().expect("current_exe");
	let output = Command::new(&exe)
		.args(["--exact", CHILD_TEST_NAME, "--nocapture"])
		.env(CHILD_ENV, "1")
		.output()
		.expect("spawn child");

	assert!(
		!output.status.success(),
		"child should have aborted; stdout={:?} stderr={:?}",
		String::from_utf8_lossy(&output.stdout),
		String::from_utf8_lossy(&output.stderr),
	);

	let stderr = String::from_utf8_lossy(&output.stderr);
	assert!(
		stderr.contains("does not declare the corresponding capability"),
		"missing abort message; stderr={}",
		stderr
	);
	assert!(stderr.contains("Update"), "missing Update capability in message; stderr={}", stderr);
	assert!(stderr.contains("update"), "missing diff kind in message; stderr={}", stderr);
}

fn run_child() {
	tracing_subscriber::fmt().with_writer(std::io::stderr).with_ansi(false).without_time().init();

	let mut diffs = Diffs::new();
	diffs.push(Diff::update(rows_of(&layout_of(&[]), Vec::new()), rows_of(&layout_of(&[]), Vec::new())));
	let change =
		Change::from_flow(OperatorId(42), ChangeVersion::from(CommitVersion(0)), diffs, DateTime::default());

	let caps = &[OperatorCapability::Insert];
	assert!(!caps.contains(&OperatorCapability::Update));

	enforce_apply_capabilities(OperatorId(42), caps, &change);

	unreachable!("enforce_apply_capabilities should have aborted on update diff");
}
