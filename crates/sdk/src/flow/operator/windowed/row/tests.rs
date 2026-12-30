// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;

use reifydb_flow_window::{
	accumulator::{MergeAccumulator, TailShare, UnmergeAccumulator, WindowAccumulator},
	coord::{ByDateTime, ByU8, SlotSpan},
	driver::rolling::rolling_cutoff,
	engine::pane::PaneFold,
	span::WindowSpan,
};
use reifydb_model::{
	common::{OnEmpty, WindowKind, WindowNeeds, WindowRequirements, WindowSize, WindowSizeDomain},
	interface::catalog::flow::OperatorId,
	operator_with::{ApplyWith, Windows, WithSpan},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_testing::sdk::last_value::LastValue;
use reifydb_value::{
	config::ExtensionParams,
	value::{datetime::DateTime, duration::Duration},
};

use super::*;
use crate::{
	flow::operator::{MountedOperator, context::Windowed, view::ColumnsView, windowed::operator::Invertible},
	row,
};

#[reifydb_macro::operator_state]
#[derive(Clone, HeapSize)]
struct Out {
	v: i64,
}

row!(Out {
	v: i64
});

struct Probe<C, G> {
	settings_seen: Mutex<Vec<Option<C>>>,
	_group: PhantomData<fn() -> G>,
}

macro_rules! probe {
	($coord:ty, $group:ty, $immutable:ty, $seen:expr) => {
		impl OperatorMetadata for Probe<$immutable, $group> {
			const NAME: &'static str = "probe";
			const VERSION: &'static str = "0";
			const DESCRIPTION: &'static str = "probe";
			const PARAMETERS: &'static [OperatorParameter] = &[];
			const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
			const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
			const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
		}

		impl WindowedOperator for Probe<$immutable, $group> {
			type Coord = $coord;
			type GroupKey = $group;
			type Accumulator = LastValue<i64>;
			type Output = Out;

			fn create(_: OperatorId, _: &ExtensionParams) -> Result<Self, SdkError> {
				Ok(Self {
					settings_seen: Mutex::new(Vec::new()),
					_group: PhantomData,
				})
			}

			fn coord(
				&self,
				cols: &impl crate::flow::operator::view::ColumnsView,
				rows: &[usize],
			) -> Result<Vec<Option<$coord>>, SdkError> {
				rows.iter()
					.map(|&i| {
						cols.row(i)
							.as_ref()
							.map(|_| -> Result<Option<$coord>, SdkError> { Ok(None) })
							.transpose()
							.map(Option::flatten)
					})
					.collect()
			}

			fn extract(
				&self,
				_: &mut impl GuestContext<Windowed>,
				cols: &impl crate::flow::operator::view::ColumnsView,
				rows: &[usize],
			) -> Result<Vec<Option<($group, i64)>>, SdkError> {
				rows.iter()
					.map(|&i| {
						cols.row(i)
							.as_ref()
							.map(|_| -> Result<Option<($group, i64)>, SdkError> {
								Ok(None)
							})
							.transpose()
							.map(Option::flatten)
					})
					.collect()
			}

			fn new_accumulator(&self, settings: &WindowSettings<$coord>) -> LastValue<i64> {
				self.settings_seen.lock().push($seen(settings));
				LastValue::default()
			}
		}

		impl Emit for Probe<$immutable, $group> {
			type Kinds = crate::flow::operator::windowed::operator::NoRolling;

			fn build_output(&self, _: &$group, _: WindowSpan<$coord>, _: &i64) -> Option<Out> {
				None
			}
		}
	};
}

probe!(ByDateTime, u32, Duration, |s: &WindowSettings<ByDateTime>| s.immutable);
probe!(ByU8, u64, SlotSpan, |s: &WindowSettings<ByU8>| s.immutable);

type TimeProbe = Probe<Duration, u32>;
type SlotProbe = Probe<SlotSpan, u64>;

fn secs(n: i64) -> Duration {
	Duration::from_seconds(n).unwrap()
}

fn params() -> ExtensionParams {
	ExtensionParams::new("probe", Default::default())
}

fn tumbling_time(size: i64, drop_span: Option<i64>, immutable: Option<i64>) -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(secs(size)),
			},
			immutable.map(|n| WithSpan::Duration(secs(n))),
		),
		drop: drop_span.map(|n| WithSpan::Duration(secs(n))),
		forget: None,
	}
}

fn time_driver(with: &ApplyWith) -> RowDriver<TimeProbe> {
	RowDriver::<TimeProbe>::create(OperatorId(1), &params(), with).unwrap()
}

#[test]
fn the_span_is_the_declared_size_aligned_down_from_the_coordinate() {
	let coord = ByDateTime(DateTime::from_ymd_hms(2024, 1, 15, 10, 30, 25).unwrap());
	let minute = time_driver(&tumbling_time(60, None, None));
	let five_minutes = time_driver(&tumbling_time(300, None, None));

	assert_eq!(
		WindowSpan::for_coord(coord, minute.members[0].settings.fixed_size()),
		WindowSpan::new(
			ByDateTime(DateTime::from_ymd_hms(2024, 1, 15, 10, 30, 0).unwrap()),
			ByDateTime(DateTime::from_ymd_hms(2024, 1, 15, 10, 31, 0).unwrap())
		)
	);
	assert_eq!(
		WindowSpan::for_coord(coord, five_minutes.members[0].settings.fixed_size()),
		WindowSpan::new(
			ByDateTime(DateTime::from_ymd_hms(2024, 1, 15, 10, 30, 0).unwrap()),
			ByDateTime(DateTime::from_ymd_hms(2024, 1, 15, 10, 35, 0).unwrap())
		)
	);
}

#[test]
fn the_accumulator_receives_immutable_from_with_and_none_when_it_is_omitted() {
	let declared = time_driver(&tumbling_time(60, Some(20), Some(15)));
	let omitted = time_driver(&tumbling_time(60, Some(20), None));

	declared.aggregator.new_accumulator(&declared.members[0].settings);
	omitted.aggregator.new_accumulator(&omitted.members[0].settings);

	assert_eq!(*declared.aggregator.settings_seen.lock(), vec![Some(secs(15))]);
	assert_eq!(*omitted.aggregator.settings_seen.lock(), vec![None]);
	assert_eq!(declared.members[0].settings.drop, secs(20));
}

#[test]
fn a_slot_sized_driver_takes_its_span_and_immutable_from_the_slots() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			Some(WithSpan::Slots(2)),
		),
		drop: Some(WithSpan::Slots(4)),
		forget: None,
	};

	let driver = RowDriver::<SlotProbe>::create(OperatorId(1), &params(), &with).unwrap();

	assert_eq!(driver.members[0].settings.size, Some(SlotSpan::of(10)));
	assert_eq!(driver.members[0].settings.drop, SlotSpan::of(4));
	assert_eq!(driver.members[0].settings.immutable, Some(SlotSpan::of(2)));
	assert_eq!(
		WindowSpan::for_coord(ByU8(23), driver.members[0].settings.fixed_size()),
		WindowSpan::new(ByU8(20), ByU8(30))
	);
}

#[test]
fn a_plain_driver_refuses_a_forget() {
	let with = ApplyWith {
		forget: Some(secs(3_600)),
		..tumbling_time(60, Some(20), None)
	};

	let Err(err) = RowDriver::<TimeProbe>::create(OperatorId(1), &params(), &with) else {
		panic!("a plain driver must refuse a forget");
	};

	assert!(err.to_string().contains("FLOW_080"), "expected FLOW_080, got: {err}");
}

#[test]
fn a_slot_sized_sliding_window_slides_by_slots() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Sliding {
				size: WindowSize::Slots(10),
				slide: WindowSize::Slots(4),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	let driver = RowDriver::<SlotProbe>::create(OperatorId(1), &params(), &with).unwrap();
	let slide = driver.members[0].settings.slide.expect("a sliding view keeps its slide");

	assert_eq!(driver.members[0].settings.slide, Some(SlotSpan::of(4)));
	assert_eq!(
		WindowSpan::covering(ByU8(23), driver.members[0].settings.fixed_size(), slide)
			.expect("every window around slot 23 ends before the maximum"),
		vec![WindowSpan::new(ByU8(16), ByU8(26)), WindowSpan::new(ByU8(20), ByU8(30)),]
	);
}

#[test]
fn create_refuses_a_window_that_is_not_tumbling() {
	let rolling = ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(secs(60)),
				lag: None,
				pane: None,
				on_empty: OnEmpty::Remove,
			},
			None,
		),
		drop: None,
		forget: None,
	};

	assert!(RowDriver::<TimeProbe>::create(OperatorId(1), &params(), &rolling).is_err());
	assert!(RowDriver::<TimeProbe>::create(OperatorId(1), &params(), &ApplyWith::default()).is_err());
}

#[test]
fn a_plain_operator_with_no_rolling_kinds_publishes_tumbling_sliding_and_session() {
	assert_eq!(
		<RowDriver<TimeProbe> as MountedOperator>::WINDOW,
		WindowRequirements {
			takes_window: true,
			kinds: &["tumbling", "sliding", "session"],
			domain: WindowSizeDomain::Time,
			needs: WindowNeeds::NONE,
		}
	);
}

#[test]
fn a_slot_coordinate_plain_operator_does_not_publish_session() {
	assert_eq!(<RowDriver<SlotProbe> as MountedOperator>::WINDOW.kinds, &["tumbling", "sliding"]);
}

#[test]
fn a_slot_coordinate_operator_publishes_slots_and_a_time_one_publishes_time() {
	assert_eq!(<RowDriver<SlotProbe> as MountedOperator>::WINDOW.domain, WindowSizeDomain::Slots);
	assert_eq!(<RowDriver<TimeProbe> as MountedOperator>::WINDOW.domain, WindowSizeDomain::Time);
}

struct SpanProbe {
	spans: Mutex<Vec<WindowSpan<ByDateTime>>>,
}

impl OperatorMetadata for SpanProbe {
	const NAME: &'static str = "span_probe";
	const VERSION: &'static str = "0";
	const DESCRIPTION: &'static str = "span probe";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for SpanProbe {
	type Coord = ByDateTime;
	type GroupKey = u32;
	type Accumulator = LastValue<i64>;
	type Output = Out;

	fn create(_: OperatorId, _: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self {
			spans: Mutex::new(Vec::new()),
		})
	}

	fn coord(&self, _: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByDateTime>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn extract(
		&self,
		_: &mut impl GuestContext<Windowed>,
		_: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(u32, i64)>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn new_accumulator(&self, _: &WindowSettings<ByDateTime>) -> LastValue<i64> {
		LastValue::default()
	}
}

impl Emit for SpanProbe {
	type Kinds = crate::flow::operator::windowed::operator::NoRolling;

	fn build_output(&self, _: &u32, span: WindowSpan<ByDateTime>, _: &i64) -> Option<Out> {
		self.spans.lock().push(span);
		None
	}
}

fn rolling_lagged(size: i64, pane: i64, lag: Option<i64>) -> WindowSettings<ByDateTime> {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(secs(size)),
				lag: lag.map(secs),
				pane: Some(secs(pane)),
				on_empty: OnEmpty::Remove,
			},
			None,
		),
		drop: None,
		forget: None,
	};
	<ByDateTime as SealDomain>::window_settings_of(&with).unwrap()
}

fn at(seconds: i64) -> ByDateTime {
	ByDateTime(DateTime::from_millis(seconds * 1_000))
}

#[test]
fn a_lagged_rolling_cutoff_reaches_back_size_plus_lag() {
	let lagged = rolling_lagged(5, 1, Some(2));
	let unlagged = rolling_lagged(5, 1, None);

	assert_eq!(
		rolling_cutoff(at(20), lagged.fixed_size(), lagged.lag.unwrap_or_default(), Some(secs(1))),
		Some(at(13))
	);
	assert_eq!(
		rolling_cutoff(at(20), unlagged.fixed_size(), unlagged.lag.unwrap_or_default(), Some(secs(1))),
		Some(at(15))
	);
}

#[test]
fn a_lagged_rolling_output_span_ends_lag_before_the_newest_pane() {
	let probe = SpanProbe::create(OperatorId(1), &params()).unwrap();
	let mut accumulator = LastValue::default();
	accumulator.add(&[7]);

	rolling_output(&probe, &rolling_lagged(5, 1, Some(2)), secs(1), &1, at(20), &accumulator);
	rolling_output(&probe, &rolling_lagged(5, 1, None), secs(1), &1, at(20), &accumulator);

	assert_eq!(
		*probe.spans.lock(),
		vec![WindowSpan::new(at(14), at(19)), WindowSpan::new(at(16), at(21))],
		"the lagged span must end at newest - lag + pane, the unlagged one at newest + pane"
	);
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default, HeapSize)]
struct Tally {
	total: i64,
	rows: u64,
}

impl WindowAccumulator for Tally {
	type Contributions = Vec<i64>;
	type Output = i64;

	fn add(&mut self, contributions: &[i64]) {
		self.total += contributions.iter().sum::<i64>();
		self.rows += contributions.len() as u64;
	}

	fn remove(&mut self, contributions: &[i64]) {
		self.total -= contributions.iter().sum::<i64>();
		self.rows -= contributions.len() as u64;
	}

	fn finalize(&self) -> Option<i64> {
		(self.rows > 0).then_some(self.total)
	}
}

impl TailShare<ByDateTime> for Tally {}

impl MergeAccumulator for Tally {
	fn merge(&mut self, other: &Self) {
		self.total += other.total;
		self.rows += other.rows;
	}
}

impl UnmergeAccumulator for Tally {
	fn unmerge(&mut self, other: &Self) {
		self.total -= other.total;
		self.rows -= other.rows;
	}
}

struct TallyProbe;

impl OperatorMetadata for TallyProbe {
	const NAME: &'static str = "tally";
	const VERSION: &'static str = "0";
	const DESCRIPTION: &'static str = "tally";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for TallyProbe {
	type Coord = ByDateTime;
	type GroupKey = u32;
	type Accumulator = Tally;
	type Output = Out;

	fn create(_: OperatorId, _: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, _: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByDateTime>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn extract(
		&self,
		_: &mut impl GuestContext<Windowed>,
		_: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(u32, i64)>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn new_accumulator(&self, _: &WindowSettings<ByDateTime>) -> Tally {
		Tally::default()
	}
}

impl Emit for TallyProbe {
	type Kinds = Invertible;

	fn build_output(&self, _: &u32, _: WindowSpan<ByDateTime>, total: &i64) -> Option<Out> {
		Some(Out {
			v: *total,
		})
	}
}

#[test]
fn an_invertible_rolling_operator_runs_on_a_running_total() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(secs(60)),
				lag: None,
				pane: Some(secs(10)),
				on_empty: OnEmpty::Remove,
			},
			None,
		),
		drop: None,
		forget: None,
	};
	let driver = RowDriver::<TallyProbe>::create(OperatorId(1), &params(), &with).unwrap();

	assert_eq!(
		driver.members[0].rolling.as_ref().map(|mode| mode.engine.fold()),
		Some(PaneFold::Running),
		"an invertible operator must fold its rolling panes on a running total"
	);
}
