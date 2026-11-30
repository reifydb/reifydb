// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{catalog::flow::OperatorId, change::Change},
};
use reifydb_value::value::{datetime::DateTime, row_number::RowNumber};

use super::batch_time_of;
use crate::generator::{insert, row};

#[test]
fn the_batch_time_is_the_latest_row_time() {
	let early = DateTime::from_epoch_millis(1_000).unwrap();
	let late = DateTime::from_epoch_millis(9_000).unwrap();

	let change = change_at(&[early, late, early]);
	assert_eq!(batch_time_of(&change).expect("the batch time reads"), late);

	let stamped = DateTime::from_epoch_millis(4_242).unwrap();
	let timeless = Change::from_flow(OperatorId(1), ChangeVersion::from(CommitVersion(1)), Vec::new(), stamped);
	assert_eq!(batch_time_of(&timeless).expect("the batch time reads"), stamped);
}

fn change_at(times: &[DateTime]) -> Change {
	insert(times
		.iter()
		.enumerate()
		.map(|(index, at)| row(RowNumber(index as u64 + 1), 1, index as i64, *at))
		.collect())
}
