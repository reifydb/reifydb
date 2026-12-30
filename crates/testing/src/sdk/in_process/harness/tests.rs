// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::IntoEncodedKey,
	row::{operator::state::decode, pod::EncodedPodRow},
};
use reifydb_model::{
	interface::flow::OperatorCapability,
	key::operator::state::{UnmanagedKey, range::unmanaged_key},
};
use reifydb_sdk::flow::operator::{
	UnmanagedMount, UnmanagedOperator,
	column::operator::OperatorColumn,
	context::{ClassState, GuestContext, Unmanaged},
	parameter::OperatorParameter,
	view::{ChangeView, ColumnsView, DiffView, RowView},
};
use reifydb_value::value::{row_number::RowNumber, value_type::ValueType};

use super::*;
use crate::sdk::builders::operator_values_layout;

struct StatefulTestOperator;

impl OperatorMetadata for StatefulTestOperator {
	const NAME: &'static str = "stateful_test_operator";
	const VERSION: &'static str = "1.0.0";
	const DESCRIPTION: &'static str = "Stateful test operator that stores values";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl UnmanagedOperator for StatefulTestOperator {
	const UNMANAGED_BECAUSE: &'static str = "test operator";

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Unmanaged>, change: impl ChangeView) -> Result<(), SdkError> {
		for index in 0..change.diff_count() {
			let Some(diff) = change.diff(index) else {
				continue;
			};
			let Some(post) = diff.post() else {
				continue;
			};
			for index in 0..post.row_count() {
				let row = post.row(index).expect("every counted row resolves");
				let (Some(row_number), Some(value)) = (row.row_number(), row.i64("field0")?) else {
					continue;
				};
				ctx.state().set(&[(probe_row_key(row_number), value)])?;
			}
		}
		Ok(())
	}
}

fn probe_row_key(row_number: RowNumber) -> UnmanagedKey {
	unmanaged_key(format!("row_{}", row_number.0).into_encoded_key().as_ref())
		.expect("a probe row key must fit the keyspace's id width")
}

fn stored_value(harness: &InProcessOperatorHarness<UnmanagedMount<StatefulTestOperator>>, row: u64) -> i64 {
	let inner = probe_row_key(RowNumber(row));
	let (group, keyspace, suffix) =
		OperatorStateKey::decode_inner(inner.as_ref().as_slice()).expect("a probe key decodes");
	let key = OperatorStateKey::encoded(harness.operator_id(), group, keyspace, suffix);
	let bytes = harness.snapshot_state().remove(&key).unwrap_or_else(|| panic!("row {row} not found in state"));
	decode(&EncodedPodRow::from(bytes)).expect("a stored probe value decodes")
}

#[test]
fn test_harness_multiple_operations() {
	let mut harness = InProcessOperatorHarnessBuilder::<UnmanagedMount<StatefulTestOperator>>::new()
		.with_input_layout(operator_values_layout([ValueType::Int64]).expect("the input layout builds"))
		.build()
		.expect("Failed to build harness");

	let input1 = TestChangeBuilder::new()
		.insert_row(1, vec![Value::Int64(10i64)])
		.insert_row(2, vec![Value::Int64(20i64)])
		.build();

	harness.apply(input1).expect("First apply failed");

	assert_eq!(harness.snapshot_state().len(), 2);

	let input2 = TestChangeBuilder::new().insert_row(RowNumber(3), vec![Value::Int64(30i64)]).build();

	harness.apply(input2).expect("Second apply failed");

	assert_eq!(stored_value(&harness, 1), 10i64);
	assert_eq!(stored_value(&harness, 2), 20i64);
	assert_eq!(stored_value(&harness, 3), 30i64);

	assert_eq!(harness.snapshot_state().len(), 3);
}

#[test]
fn counting_records_every_host_call_of_an_apply_and_leaves_its_result_unchanged() {
	let input = || {
		TestChangeBuilder::new()
			.insert_row(1, vec![Value::Int64(10i64)])
			.insert_row(2, vec![Value::Int64(20i64)])
			.build()
	};
	let mut plain = InProcessOperatorHarnessBuilder::<UnmanagedMount<StatefulTestOperator>>::new()
		.with_input_layout(operator_values_layout([ValueType::Int64]).expect("the input layout builds"))
		.build()
		.expect("a plain harness builds");
	let mut counted = InProcessOperatorHarnessBuilder::<UnmanagedMount<StatefulTestOperator>>::new()
		.with_input_layout(operator_values_layout([ValueType::Int64]).expect("the input layout builds"))
		.counting()
		.build()
		.expect("a counting harness builds");

	let plain_out = plain.apply(input()).expect("plain apply");
	let counted_out = counted.apply(input()).expect("counted apply");

	assert_eq!(format!("{counted_out:?}"), format!("{plain_out:?}"));
	assert_eq!(counted.snapshot_state(), plain.snapshot_state());
	assert_eq!(counted.calls(), &[("state_set", 1), ("state_set", 1)]);

	counted.clear_calls();
	assert!(counted.calls().is_empty(), "clear_calls must drop every recorded call");
}

#[test]
#[should_panic(expected = "counting()")]
fn calls_on_a_harness_built_without_counting_panics() {
	let harness = InProcessOperatorHarnessBuilder::<UnmanagedMount<StatefulTestOperator>>::new()
		.build()
		.expect("a plain harness builds");
	let _ = harness.calls();
}
