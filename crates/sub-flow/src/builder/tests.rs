// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::any::type_name;

use reifydb_model::{
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	operator_with::ApplyWith,
};
use reifydb_sdk::{
	error::SdkError,
	flow::{
		operator::{
			ManagedMount, NostateMount, NostateOperator, OperatorMetadata, UnmanagedMount,
			column::operator::OperatorColumn,
			context::{GuestContext, Nostate},
			kind::{Mounted, NostateKind, OperatorKind},
			parameter::OperatorParameter,
			sample::{Bars, CarriedBars, Counter, Latest, Rename, RollingBars, Sides, TopRows},
			view::ChangeView,
			windowed::{
				row::{Carry, RowDriver},
				top_k::TopKDriver,
			},
		},
		port::shim::extern_c::ExternCTable,
	},
};
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::{config::ExtensionParams, value::duration::Duration};
use tracing::Level;

use super::FlowConfigurator;
use crate::operator::{
	loader::tests::open_table,
	registry::{CustomOperators, OperatorSource, tests::logged},
};

struct OtherCounter;

impl OperatorMetadata for OtherCounter {
	const NAME: &'static str = Counter::NAME;
	const VERSION: &'static str = "9.9.9";
	const DESCRIPTION: &'static str = "takes the name of the counter";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for OtherCounter {
	type Kind = NostateKind;
}

impl NostateOperator for OtherCounter {
	fn create(_: OperatorId, _: &ExtensionParams, _: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn apply(&mut self, _: &mut impl GuestContext<Nostate>, _: impl ChangeView) -> Result<(), SdkError> {
		Ok(())
	}
}

fn operators(configurator: FlowConfigurator) -> CustomOperators {
	configurator.configure().custom_operators
}

fn assert_kind<T, Adapter>()
where
	T: OperatorKind + 'static,
	Adapter: 'static,
{
	let native = operators(FlowConfigurator::new().register_operator::<T>());
	let entry = native.iter().next().expect("the operator is registered");
	assert_eq!(entry.source, OperatorSource::Native(type_name::<Adapter>()));

	let table = ExternCTable::of::<Mounted<T>>();
	assert_eq!(open_table(&table).unwrap(), entry.descriptor, "a plugin must describe itself like the native");
}

#[test]
fn each_kind_registers_and_exports_through_its_own_adapter() {
	// Bars and RollingBars implement Emit like TopRows, so only the declared kind may pick top-k.
	assert_kind::<Counter, ManagedMount<Counter>>();
	assert_kind::<Latest, UnmanagedMount<Latest>>();
	assert_kind::<Rename, NostateMount<Rename>>();
	assert_kind::<Sides, NostateMount<Sides>>();
	assert_kind::<Bars, RowDriver<Bars>>();
	assert_kind::<RollingBars, RowDriver<RollingBars>>();
	assert_kind::<CarriedBars, RowDriver<CarriedBars, Carry>>();
	assert_kind::<TopRows, TopKDriver<TopRows>>();
}

#[test]
fn the_first_native_operator_of_a_name_wins_and_the_other_is_logged_once() {
	let mut operators =
		operators(FlowConfigurator::new().register_operator::<Counter>().register_operator::<OtherCounter>());
	assert_eq!(operators.get(Counter::NAME).unwrap().descriptor.version, Counter::VERSION);

	let logs = logged(|| {
		operators.report_skipped();
		operators.report_skipped();
	});
	let [(Level::ERROR, text)] = logs.as_slice() else {
		panic!("one skipped operator must leave exactly one error, got {logs:?}");
	};
	for named in [Counter::NAME, type_name::<Mounted<Counter>>(), type_name::<Mounted<OtherCounter>>()] {
		assert!(text.contains(named), "{text} must name {named}");
	}
}

#[test]
fn a_registered_operator_runs_in_a_view() {
	let db = TestDb::builder().running_clock().with_flow(|flow| flow.register_operator::<Latest>()).memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { name: utf8, price: float64 }");
	db.admin("CREATE DEFERRED VIEW app::v { name: utf8, count: uint64 } AS { FROM app::t APPLY latest{} }");
	db.command("INSERT app::t [{ name: 'a', price: 1.0 }]");
	db.command("INSERT app::t [{ name: 'a', price: 1.0 }]");

	// The second row carries what the first one left in state, so it is only there when both went through the port.
	assert_eq!(db.await_row_count("FROM app::v", 2, Duration::from_seconds_const(5)), 2);
	assert_eq!(db.row_count("FROM app::v FILTER { count > 0 }"), 1);
}
