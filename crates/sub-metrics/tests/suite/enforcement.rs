// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! The gauge rule is enforced where tables are born: registration of a `current` table carrying a Counter
//! column must fail at boot, not surface wrong numbers at query time.

use reifydb_catalog_api::vtable::user::{UserVTable, UserVTableColumn};
use reifydb_catalog_impl::{bootstrap::bootstrap_system_objects, cache_of};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::event::EventBus;
use reifydb_model::{interface::catalog::id::object::NamespaceId, metrics::sample::MetricKind};
use reifydb_testing::engine::TestEngine;
use reifydb_value::value::value_type::{ValueType, type_spec::TypeSpec};

#[derive(Clone)]
struct CounterTable;

impl UserVTable for CounterTable {
	fn vtable(&self) -> Vec<UserVTableColumn> {
		vec![
			UserVTableColumn::new("ts", TypeSpec::bare(ValueType::DateTime), MetricKind::Dimension),
			UserVTableColumn::new("evictions", TypeSpec::bare(ValueType::Uint64), MetricKind::Counter),
		]
	}

	fn get(&self) -> (RowLayout, Vec<Row>) {
		(RowLayout::default(), Vec::new())
	}
}

#[test]
fn a_current_table_with_a_counter_column_is_rejected_at_registration() {
	// Failing at boot beats CI: a Counter in ::current is exactly the partially-sums-up
	// inconsistency the redesign removed, and no code path may reintroduce it silently.
	let engine = TestEngine::new();
	let result = (*engine).register_virtual_table(NamespaceId::SYSTEM_METRIC, "current", CounterTable);
	assert!(result.is_err(), "a Counter column in a table named 'current' must be rejected");
}

#[test]
fn the_same_columns_register_fine_under_any_other_name() {
	// The rule is about the ::current contract, not about counters in general; ::total is
	// exactly where cumulative counters belong.
	let engine = TestEngine::new();
	let services = engine.services();
	let eventbus: EventBus = services.ioc.resolve::<EventBus>().expect("EventBus must be in TestEngine IoC");
	bootstrap_system_objects(
		engine.multi(),
		engine.single(),
		&cache_of(&services.catalog).clone(),
		&eventbus,
		&services.runtime_context,
	)
	.expect("bootstrap must succeed");
	let result = (*engine).register_virtual_table(NamespaceId::SYSTEM_METRIC, "total", CounterTable);
	assert!(result.is_ok(), "a Counter column outside 'current' must register: {:?}", result.err());
}
