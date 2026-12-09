// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff, Diffs},
	},
};
use reifydb_testing_flow::rows::{batch_of, layout_of};
use reifydb_value::value::datetime::DateTime;

use super::*;

fn change(diffs: Vec<Diff>) -> Change {
	let mut sv = Diffs::new();
	for d in diffs {
		sv.push(d);
	}
	Change::from_flow(OperatorId(1), ChangeVersion::from(CommitVersion(0)), sv, DateTime::default())
}

fn insert() -> Diff {
	Diff::insert(batch_of(&layout_of(&[]), &[]))
}

fn update() -> Diff {
	Diff::update(batch_of(&layout_of(&[]), &[]), batch_of(&layout_of(&[]), &[]))
}

fn remove() -> Diff {
	Diff::remove(batch_of(&layout_of(&[]), &[]))
}

#[test]
fn insert_only_caps_reject_update_diff() {
	let c = change(vec![update()]);
	assert_eq!(
		check_apply(&[OperatorCapability::Insert], &c),
		Err(CapabilityViolation::Apply {
			kind: "update",
			missing: OperatorCapability::Update,
		})
	);
}

#[test]
fn insert_only_caps_reject_remove_diff() {
	let c = change(vec![remove()]);
	assert_eq!(
		check_apply(&[OperatorCapability::Insert], &c),
		Err(CapabilityViolation::Apply {
			kind: "remove",
			missing: OperatorCapability::Delete,
		})
	);
}

#[test]
fn update_only_caps_reject_insert_diff() {
	let c = change(vec![insert()]);
	assert_eq!(
		check_apply(&[OperatorCapability::Update], &c),
		Err(CapabilityViolation::Apply {
			kind: "insert",
			missing: OperatorCapability::Insert,
		})
	);
}

#[test]
fn zero_caps_reject_insert_diff() {
	let c = change(vec![insert()]);
	assert_eq!(
		check_apply(&[], &c),
		Err(CapabilityViolation::Apply {
			kind: "insert",
			missing: OperatorCapability::Insert,
		})
	);
}

#[test]
fn all_standard_caps_accept_all_diff_kinds() {
	let c = change(vec![insert(), update(), remove()]);
	assert_eq!(check_apply(OperatorCapability::STANDARD, &c), Ok(()));
}

#[test]
fn empty_diffs_accepted_with_zero_caps() {
	let c = change(vec![]);
	assert_eq!(check_apply(&[], &c), Ok(()));
}

#[test]
fn check_apply_first_violation_in_diff_list_wins() {
	let c = change(vec![insert(), update(), remove()]);
	assert_eq!(
		check_apply(&[OperatorCapability::Insert], &c),
		Err(CapabilityViolation::Apply {
			kind: "update",
			missing: OperatorCapability::Update,
		})
	);
}
