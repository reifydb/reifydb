// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	interface::flow::OperatorCapability,
	key::operator::state::{group::GroupId, range::managed_key_in},
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		ManagedMount, ManagedOperator,
		column::operator::OperatorColumn,
		context::{ClassState, GuestContext, Managed},
		parameter::OperatorParameter,
		view::ChangeView,
	},
};
use reifydb_value::{factory::time::secs, value::value_type::ValueType};

use super::*;
use crate::sdk::builders::{TestRowBuilder, table_values_layout};

struct ManagedWriter;

impl OperatorMetadata for ManagedWriter {
	const NAME: &'static str = "managed_writer";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "Writes one managed key per apply";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl ManagedOperator for ManagedWriter {
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(ManagedWriter)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Managed>, _change: impl ChangeView) -> Result<(), SdkError> {
		let group = GroupId::of(&EncodedKey::new("group".as_bytes()));
		ctx.state().set(&[(managed_key_in(group, &[]).expect("an empty id fits the keyspace"), 1i64)])?;
		Ok(())
	}
}

#[test]
fn a_managed_operator_can_write_state_through_the_harness() {
	let with = ApplyWith {
		forget: Some(secs(120)),
		..ApplyWith::default()
	};
	let mut harness = GuestOperatorHarness::<ManagedMount<ManagedWriter>>::builder()
		.with(with)
		.with_input_layout(table_values_layout([ValueType::Int64]).expect("the input layout builds"))
		.build()
		.expect("harness build");

	harness.insert(TestRowBuilder::new(1u64, DateTime::default()).with_values(vec![Value::Int64(1)]).build());

	assert_eq!(harness.history_len(), 1, "the managed write must complete and be recorded");
}
