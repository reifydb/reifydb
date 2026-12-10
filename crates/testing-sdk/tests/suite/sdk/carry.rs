// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::shape::RowShapeField;
use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowRequirements, WindowSize, WindowSizeDomain},
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, WithSpan},
};
use reifydb_flow_async::{
	operator::state::seal::coord::Coord,
	window::{
		accumulator::invertible::entry_map::EntryMapAccumulator, coord::ByDateTime, settings::WindowSettings,
		span::WindowSpan,
	},
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Windowed},
		view::{ColumnsView, RowView},
		windowed::{
			carry::CarryDriver,
			operator::{CarryEmit, WindowedOperator},
		},
	},
	row,
};
use reifydb_testing_chaos::operator::event::Row as CoreRow;
use reifydb_testing_sdk::{
	builders::{TestChangeBuilder, TestOperatorRowBuilder, operator_layout},
	in_process::harness::InProcessOperatorHarnessBuilder,
};
use reifydb_value::{
	config::ExtensionParams,
	factory::time::millis,
	value::{Value, constraint::TypeConstraint, datetime::DateTime, value_type::ValueType},
};

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct CarryOut {
	group: String,
	window_start: u64,
	sum: f64,
	carry_in: f64,
	has_carry: bool,
}

row!(CarryOut {
	group: String,
	window_start: u64,
	sum: f64,
	carry_in: f64,
	has_carry: bool
});

struct Probe;

impl Probe {
	fn output(
		group: &str,
		span: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, f64>,
		prev_carry: Option<&f64>,
	) -> Option<CarryOut> {
		(!value.is_empty()).then(|| CarryOut {
			group: group.to_owned(),
			window_start: span.start.to_order(),
			sum: value.values().sum(),
			carry_in: prev_carry.copied().unwrap_or(0.0),
			has_carry: prev_carry.is_some(),
		})
	}

	fn contribution(row: &impl RowView) -> Result<Option<(String, (u64, f64))>, SdkError> {
		let (Some(group), Some(ts), Some(price)) = (row.utf8("group")?, row.u64("ts")?, row.f64("price")?)
		else {
			return Ok(None);
		};
		Ok(Some((group.to_string(), (ts, price))))
	}
}

impl OperatorMetadata for Probe {
	const NAME: &'static str = "probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test fixture";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "group",
			type_constraint: TypeConstraint::unconstrained(ValueType::Utf8),
			description: "group",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "window_start",
			type_constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			description: "window_start",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "sum",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "sum",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "carry_in",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "carry_in",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "has_carry",
			type_constraint: TypeConstraint::unconstrained(ValueType::Bool),
			description: "has_carry",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for Probe {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = EntryMapAccumulator<u64, f64>;
	type Output = CarryOut;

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
	) -> Result<Vec<Option<(String, (u64, f64))>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(String, (u64, f64))>, SdkError> {
						Probe::contribution(row)
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> EntryMapAccumulator<u64, f64> {
		EntryMapAccumulator::default()
	}
}

impl CarryEmit for Probe {
	type Carry = f64;

	fn build_output(
		&self,
		group: &String,
		span: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, f64>,
		prev: Option<&f64>,
	) -> Option<CarryOut> {
		Probe::output(group, span, value, prev)
	}

	fn carry_forward(&self, value: &BTreeMap<u64, f64>, _prev: Option<&f64>) -> Option<f64> {
		value.last_key_value().map(|(_, v)| *v)
	}
}

fn input_fields() -> Vec<RowShapeField> {
	vec![
		RowShapeField::unconstrained("group", ValueType::Utf8),
		RowShapeField::unconstrained("ts", ValueType::Uint64),
		RowShapeField::unconstrained("price", ValueType::Float64),
	]
}

fn input_row(rn: u64, group: &str, ts: u64, price: f64) -> CoreRow {
	TestOperatorRowBuilder::new(rn)
		.with_values(vec![Value::Utf8(group.into()), Value::Uint64(ts), Value::float64(price)])
		.with_fields(input_fields())
		.with_time(DateTime::from_millis(ts as i64))
		.build()
}

fn window_with() -> ApplyWith {
	ApplyWith {
		window: Some(WindowKind::Tumbling {
			size: WindowSize::Duration(millis(60)),
		}),
		drop: Some(WithSpan::Duration(millis(3_600_000))),
		immutable: None,
		forget: None,
	}
}

macro_rules! feed_windows {
	($builder:ty, $with:expr, $windows:expr) => {{
		let mut h = <$builder>::new()
			.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
			.with($with)
			.build()
			.expect("harness");
		for i in 0..$windows as u64 {
			h.apply(TestChangeBuilder::new().insert(input_row(i + 1, "BTC", i * 60, i as f64)).build())
				.expect("apply");
		}
		h
	}};
}

fn sealed_window_with(drop_span: u64) -> ApplyWith {
	ApplyWith {
		window: Some(WindowKind::Tumbling {
			size: WindowSize::Duration(millis(60)),
		}),
		drop: Some(WithSpan::Duration(millis(drop_span))),
		immutable: None,
		forget: None,
	}
}

#[test]
fn a_carry_window_folds_past_the_first_admitted_instant_and_drops_its_accumulator_rows() {
	// Without a fold past the first admitted instant, the store grows with every window the feed crosses.
	let feed = |windows: u64| {
		let mut h = InProcessOperatorHarnessBuilder::<CarryDriver<Probe>>::new()
			.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
			.with(sealed_window_with(120))
			.build()
			.expect("harness");
		for i in 0..windows {
			h.apply(TestChangeBuilder::new().insert(input_row(i + 1, "BTC", i * 60, i as f64)).build())
				.expect("apply");
			h.advance_flow_watermark(DateTime::from_millis((i * 60) as i64)).expect("advance watermark");
		}
		h.group_state().len()
	};

	let (short, long) = (feed(20), feed(40));

	assert!(
		long <= short + 2,
		"twice the windows must not mean more state past the first admitted instant, but 20 windows left {short} rows and 40 left {long}"
	);
	assert!(long < 20, "40 windows past a 2-window drop must leave few rows, but left {long}");
}

#[test]
fn a_carry_window_with_no_immutable_keeps_every_accumulator() {
	// Without immutable the fold must not run: every window's accumulator row stays, so state grows with the
	// windows crossed. A default immutable would fold here and hide behind a bounded store.
	let short = feed_windows!(InProcessOperatorHarnessBuilder<CarryDriver<Probe>>, window_with(), 20)
		.snapshot_state()
		.len();
	let long = feed_windows!(InProcessOperatorHarnessBuilder<CarryDriver<Probe>>, window_with(), 40)
		.snapshot_state()
		.len();

	assert!(
		long >= short + 20,
		"20 more windows must add at least 20 rows without immutable, but 20 windows left {short} rows and 40 left {long}"
	);
}

#[test]
fn the_carry_driver_refuses_a_window_that_is_not_tumbling() {
	// This driver has no rolling engine; accepting a rolling window would run tumbling buckets under a rolling
	// declaration.
	let with = ApplyWith {
		window: Some(WindowKind::Rolling {
			size: WindowSize::Duration(millis(3)),
			lag: None,
			pane: None,
			on_empty: OnEmpty::Remove,
		}),
		drop: None,
		immutable: None,
		forget: None,
	};

	let Err(err) = InProcessOperatorHarnessBuilder::<CarryDriver<Probe>>::new().with(with).build() else {
		panic!("create must refuse an unsupported window kind");
	};

	assert!(err.to_string().contains("FLOW_066"), "expected FLOW_066, got: {err}");
}

#[test]
fn a_seal_frees_every_window_of_a_stopped_carry_group_that_declared_no_immutable() {
	// Without immutable nothing folds while the feed runs, so the seal is the only thing that can free the
	// windows; state left behind must not depend on how many windows the group crossed.
	let mut short = feed_windows!(InProcessOperatorHarnessBuilder<CarryDriver<Probe>>, window_with(), 5);
	let mut long = feed_windows!(InProcessOperatorHarnessBuilder<CarryDriver<Probe>>, window_with(), 40);
	let before = long.snapshot_state().len();

	short.advance_flow_watermark(DateTime::from_millis(10_000_000)).expect("advance watermark");
	long.advance_flow_watermark(DateTime::from_millis(10_000_000)).expect("advance watermark");

	let (short_after, long_after) = (short.snapshot_state().len(), long.snapshot_state().len());
	assert_eq!(long_after, short_after, "a sealed group must leave the same state however many windows it crossed");
	assert!(long_after * 10 < before, "the seal must free the windows: {before} rows before, {long_after} after");
}

#[test]
fn a_carry_operator_publishes_tumbling_only() {
	// a carry operator that published rolling would admit views it cannot run
	assert_eq!(
		<CarryDriver<Probe> as MountedOperator>::WINDOW,
		WindowRequirements {
			takes_window: true,
			kinds: &["tumbling"],
			domain: WindowSizeDomain::Time,
			needs_pane: false,
		}
	);
}
