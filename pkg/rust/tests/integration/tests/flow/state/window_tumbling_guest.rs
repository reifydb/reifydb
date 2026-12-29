// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	Value,
	model::{
		interface::{catalog::flow::OperatorId, flow::OperatorCapability},
		key::operator::state::KeyspaceId,
		metrics::heap::HeapSize,
	},
	sdk::{
		error::SdkError,
		flow::operator::{
			OperatorMetadata,
			column::operator::OperatorColumn,
			context::{GuestContext, Windowed},
			kind::{OperatorKind, WindowedKind},
			parameter::OperatorParameter,
			view::{ColumnsView, RowView},
			windowed::operator::{Emit, NoRolling, WindowedOperator},
		},
		row,
	},
	window::{
		accumulator::invertible::moments::Moments, coord::ByDateTime, settings::WindowSettings,
		span::WindowSpan,
	},
};
use reifydb_testing::{assert::column_values, db::TestDb, prelude::*};
use reifydb_value::{
	config::ExtensionParams,
	value::{constraint::TypeConstraint, duration::Duration, value_type::ValueType},
};

use crate::flow::state::{State, await_state_keys, state_keys, surface, surface_of};

const TIMEOUT: Duration = Duration::from_seconds_const(15);

const ACCUMULATORS: State = State::Everywhere(KeyspaceId::GUEST_ACCUMULATOR);

#[reifydb::r#macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct GuestWindow {
	g: i32,
	total: i64,
}

row!(GuestWindow {
	g: i32,
	total: i64
});

struct GuestTumbling;

impl WindowedOperator for GuestTumbling {
	type Coord = ByDateTime;
	type GroupKey = i32;
	type Accumulator = Moments;
	type Output = GuestWindow;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, cols: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByDateTime>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<ByDateTime>, SdkError> {
						Ok(row.row_time().map(ByDateTime))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn extract(
		&self,
		_ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(i32, f64)>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(i32, f64)>, SdkError> {
						let (Some(g), Some(v)) = (row.i32("g")?, row.i32("v")?) else {
							return Ok(None);
						};
						Ok(Some((g, v as f64)))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> Moments {
		Moments::default()
	}
}

impl Emit for GuestTumbling {
	type Kinds = NoRolling;

	fn build_output(&self, group: &i32, _span: WindowSpan<ByDateTime>, value: &Moments) -> Option<GuestWindow> {
		Some(GuestWindow {
			g: *group,
			total: value.sum() as i64,
		})
	}
}

impl OperatorMetadata for GuestTumbling {
	const NAME: &'static str = "tumbling_guest";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "Sums v per g over one-second tumbling windows";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "g",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "Group key",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "v",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "Summed value",
			dictionary_of: None,
		},
	];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "g",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "Group key",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "total",
			type_constraint: TypeConstraint::of(ValueType::Int64),
			description: "Window sum",
			dictionary_of: None,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for GuestTumbling {
	type Kind = WindowedKind;
}

fn setup() -> TestDb {
	// The guest operator is registered in process, so no dylib is built and the ABI plays no part here.
	TestDb::builder().running_clock().with_flow(|f| f.register_operator::<GuestTumbling>()).memory()
}

fn guest_operator(db: &TestDb) -> u64 {
	let rql = "FROM system::flow::operators FILTER { kind == 'Apply(tumbling_guest)' } MAP { id }";
	let result_sets = db.query(rql);
	let values = column_values(result_sets.first().expect("system::flow::operators returned no result set"), "id");
	match values.as_slice() {
		[Value::Uint64(id)] => *id,
		other => panic!("expected exactly one applied guest operator, found {other:?}"),
	}
}

fn guest_window(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, total: int64 } AS {
				FROM app::t
					| apply tumbling_guest{} with { window: tumbling, duration: 1s }
			}"#);
}

fn fill_first_window(db: &TestDb) {
	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
	db.command(r#"INSERT app::t [{ id: 2, g: 2, v: 7, ts: "2026-01-01T00:00:00.500Z" }]"#);
	db.await_row_count_advancing("FROM app::w", 2, TIMEOUT);
	await_state_keys(db, ACCUMULATORS, 2, TIMEOUT);
}

fn advance_past_the_forget_pass(db: &TestDb) {
	db.admin("call storage::advance(app::t, cast('2026-01-01T00:01:00Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);
}

#[test]
fn a_live_guest_window_reports_the_accumulator_holding_its_aggregate() {
	// Without a surface that sees live guest state, no later assertion about forgetting can mean anything.
	let db = setup();
	guest_window(&db);
	fill_first_window(&db);

	let live = state_keys(&db, ACCUMULATORS);

	assert_eq!(live, 2, "two open guest windows must each report an accumulator; surface now: {:?}", surface(&db));
}

#[test]
fn a_guest_window_that_is_still_open_keeps_its_accumulator_through_a_forget_pass() {
	// Forgetting an unsealed window would drop an aggregate that is still accepting contributions.
	let db = setup();
	guest_window(&db);
	fill_first_window(&db);

	db.admin("call storage::advance(app::t, cast('2026-01-01T00:00:00.900Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		state_keys(&db, ACCUMULATORS),
		2,
		"a window inside its seal must keep its accumulator; surface now: {:?}",
		surface(&db)
	);
}

#[test]
fn the_sealed_guest_windows_published_rows_survive_the_forget_pass() {
	// Reclamation must be silent, so freeing state must never retract what the view published.
	let db = setup();
	guest_window(&db);
	fill_first_window(&db);

	advance_past_the_forget_pass(&db);

	assert_eq!(
		db.row_count("FROM app::w FILTER { total == 5 }"),
		1,
		"sealing a guest window must not remove the row it published"
	);
	assert_eq!(db.row_count("FROM app::w FILTER { total == 7 }"), 1);
}

#[test]
fn a_sealed_guest_window_has_both_its_data_and_its_identity_forgotten() {
	// A guest operator that seals without forgetting keeps every window it ever opened, growing without bound.
	let db = setup();
	guest_window(&db);
	fill_first_window(&db);
	let operator = guest_operator(&db);
	let per_window = State::PerGroup(operator);
	assert!(
		state_keys(&db, per_window) > 0,
		"precondition: open guest windows must report state; surface now: {:?}",
		surface(&db)
	);

	advance_past_the_forget_pass(&db);

	let remaining = await_state_keys(&db, ACCUMULATORS, 0, TIMEOUT);
	assert_eq!(
		remaining,
		0,
		"a sealed guest window's accumulator must not outlive the forget pass; surface now: {:?}",
		surface(&db)
	);

	let remaining = await_state_keys(&db, per_window, 0, TIMEOUT);
	assert_eq!(
		remaining,
		0,
		"a sealed guest window must keep neither its accumulator nor the mapping addressing it; surface now: {:?}",
		surface_of(&db, operator)
	);
}
