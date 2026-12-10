// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	ConfigKey, Value, WithSubsystem,
	core::{
		interface::{catalog::flow::OperatorId, flow::OperatorCapability},
		metrics::heap::HeapSize,
		operator_with::ApplyWith,
	},
	embedded,
	sdk::{
		error::SdkError,
		flow::operator::{
			OperatorMetadata,
			column::operator::OperatorColumn,
			context::{GuestContext, Windowed},
			view::{ColumnsView, RowView},
			windowed::operator::{CarryEmit, WindowedOperator},
		},
		row,
	},
	testing::db::TestDb,
	window::{
		accumulator::invertible::moments::Moments, coord::ByDateTime, settings::WindowSettings,
		span::WindowSpan,
	},
};
use reifydb_value::{
	config::ExtensionParams,
	value::{constraint::TypeConstraint, duration::Duration, value_type::ValueType},
};

const TIMEOUT: Duration = Duration::from_seconds_const(15);

#[reifydb::r#macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct GuestCarryWindow {
	g: i32,
	total: i64,
	carried_in: i64,
}

row!(GuestCarryWindow {
	g: i32,
	total: i64,
	carried_in: i64
});

struct GuestCarry;

impl WindowedOperator for GuestCarry {
	type Coord = ByDateTime;
	type GroupKey = i32;
	type Accumulator = Moments;
	type Output = GuestCarryWindow;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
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

impl CarryEmit for GuestCarry {
	type Carry = f64;

	fn build_output(
		&self,
		group: &i32,
		_span: WindowSpan<ByDateTime>,
		value: &Moments,
		prev: Option<&f64>,
	) -> Option<GuestCarryWindow> {
		Some(GuestCarryWindow {
			g: *group,
			total: value.sum() as i64,
			carried_in: prev.copied().unwrap_or(0.0) as i64,
		})
	}

	fn carry_forward(&self, value: &Moments, prev: Option<&f64>) -> Option<f64> {
		Some(prev.copied().unwrap_or(0.0) + value.sum())
	}
}

impl OperatorMetadata for GuestCarry {
	const NAME: &'static str = "tumbling_carry_guest";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "Sums v per g over one-second tumbling windows, carrying the running total";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "g",
			type_constraint: TypeConstraint::unconstrained(ValueType::Int32),
			description: "Group key",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "v",
			type_constraint: TypeConstraint::unconstrained(ValueType::Int32),
			description: "Summed value",
			dictionary_of: None,
			optional: false,
		},
	];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "g",
			type_constraint: TypeConstraint::unconstrained(ValueType::Int32),
			description: "Group key",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "total",
			type_constraint: TypeConstraint::unconstrained(ValueType::Int64),
			description: "Window sum",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "carried_in",
			type_constraint: TypeConstraint::unconstrained(ValueType::Int64),
			description: "Running total of the earlier windows",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

fn setup() -> TestDb {
	// The guest operator is registered in process, so no dylib is built and the ABI plays no part here.
	TestDb::from(
		embedded::memory()
			.with_flow(|f| f.register_windowed_operator::<GuestCarry, _>())
			.with_config(ConfigKey::MetricsFlushInterval, Value::duration_milliseconds(10))
			.with_config(ConfigKey::MetricsSampleInterval, Value::duration_milliseconds(20))
			.build()
			.expect("build memory db with a registered carry guest operator"),
	)
}

#[test]
fn a_carry_guest_registers_and_carries_across_windows() {
	// A carry guest resolved as a plain one would publish every window with no carry in.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, total: int64, carried_in: int64 } AS {
				FROM app::t
					| apply tumbling_carry_guest{} with { window: tumbling, duration: 1s }
			}"#);

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
	db.command(r#"INSERT app::t [{ id: 2, g: 1, v: 7, ts: "2026-01-01T00:00:01.500Z" }]"#);
	db.await_row_count("FROM app::w", 2, TIMEOUT);

	assert_eq!(
		db.row_count("FROM app::w FILTER { total == 5 and carried_in == 0 }"),
		1,
		"the first window has nothing to carry in; view now: {:?}",
		db.query("FROM app::w")
	);
	assert_eq!(
		db.row_count("FROM app::w FILTER { total == 7 and carried_in == 5 }"),
		1,
		"the second window must start from the first window's total; view now: {:?}",
		db.query("FROM app::w")
	);
}
