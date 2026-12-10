// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::RowShapeField;
use reifydb_core::{
	common::{OnEmpty, OperatorClass, WindowKind, WindowRequirements, WindowSize, WindowSizeDomain},
	interface::{
		catalog::flow::OperatorId,
		flow::{OperatorCapability, from_bitmask},
	},
	key::operator::state::{KeyspaceId, OperatorStateKey},
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, WithSpan},
};
use reifydb_flow_async::{
	operator::state::seal::coord::Coord,
	window::{
		accumulator::{
			WindowAccumulator,
			invertible::{moments::Moments, multiset::Multiset, ordf64::OrdF64},
		},
		coord::ByDateTime,
		settings::WindowSettings,
		span::WindowSpan,
	},
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Windowed},
		extern_c::binding::exports::create_descriptor,
		view::{ColumnsView, RowView},
		windowed::{
			operator::{Emit, NoRolling, WindowedOperator},
			plain::PlainDriver,
		},
	},
	row,
};
use reifydb_testing_chaos::operator::event::Row as CoreRow;
use reifydb_testing_sdk::{
	builders::{TestChangeBuilder, TestOperatorRowBuilder, operator_layout},
	in_process::harness::{InProcessOperatorHarness, InProcessOperatorHarnessBuilder},
};
use reifydb_value::{
	config::ExtensionParams,
	factory::time::millis,
	value::{Value, constraint::TypeConstraint, datetime::DateTime, diff_type::DiffType, value_type::ValueType},
};

use crate::sdk::{output_layout, read};

#[test]
fn a_declared_capability_reaches_the_host_through_the_descriptor() {
	// The descriptor's capability list is the whole truth the host loads: losing a bit there
	// silently gates the wrong methods while the operator's source still looks correct.
	assert!(TestVolume::CAPABILITIES.contains(&OperatorCapability::Delete));

	let descriptor = create_descriptor::<PlainDriver<TestVolume>>();

	assert!(
		from_bitmask(descriptor.capabilities).contains(&OperatorCapability::Delete),
		"a declared capability must survive the descriptor round trip"
	);
}

#[test]
fn a_windowed_driver_descriptor_carries_its_class_and_window_and_no_reason() {
	// The host reads only these fields: one left at its default makes CREATE check the wrong class or window.
	let descriptor = create_descriptor::<PlainDriver<TestVolume>>();

	assert_eq!(OperatorClass::from_u8(descriptor.class), Some(OperatorClass::Windowed));
	assert!(descriptor.unmanaged_because.ptr.is_null());
	assert_eq!(descriptor.window.takes_window, 1);
	assert_eq!(
		WindowRequirements::kinds_from_bitmask(descriptor.window.kinds),
		Some(&["tumbling", "sliding", "session"][..])
	);
	assert_eq!(WindowSizeDomain::from_u8(descriptor.window.domain), Some(WindowSizeDomain::Time));
	assert_eq!(descriptor.window.needs_pane, 0);
}

// An invertible volume aggregator holding only running moments: the driver routes an Update
// as remove(pre)+add(post), so no per-slot map is needed to undo a contribution.

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default, HeapSize)]
struct VolumeAccumulator {
	moments: Moments,
}

impl WindowAccumulator for VolumeAccumulator {
	type Contributions = Vec<f64>;
	type Output = OrdF64;

	fn add(&mut self, contributions: &[f64]) {
		for contribution in contributions {
			self.moments.add(*contribution);
		}
	}

	fn remove(&mut self, contributions: &[f64]) {
		for contribution in contributions {
			self.moments.remove(*contribution);
		}
	}

	fn finalize(&self) -> Option<OrdF64> {
		(!self.moments.is_empty()).then(|| OrdF64::new(self.moments.sum()).expect("finite"))
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct VolumeOut {
	group: String,
	window_start: u64,
	volume: f64,
}

row!(VolumeOut {
	group: String,
	window_start: u64,
	volume: f64
});

struct TestVolume;

impl OperatorMetadata for TestVolume {
	const NAME: &'static str = "test_volume";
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
			name: "volume",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "volume",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for TestVolume {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = VolumeAccumulator;
	type Output = VolumeOut;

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
	) -> Result<Vec<Option<(String, f64)>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(String, f64)>, SdkError> {
						let (Some(group), Some(size)) = (row.utf8("group")?, row.f64("size")?)
						else {
							return Ok(None);
						};
						Ok(Some((group.to_string(), size)))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> VolumeAccumulator {
		VolumeAccumulator::default()
	}
}

impl Emit for TestVolume {
	type Kinds = NoRolling;

	fn build_output(&self, group: &String, span: WindowSpan<ByDateTime>, value: &OrdF64) -> Option<VolumeOut> {
		Some(VolumeOut {
			group: group.clone(),
			window_start: span.start.to_order(),
			volume: value.get(),
		})
	}
}

// Sealing variant: 60ms windows plus 60ms drop. Identical to TestVolume except for the seal
// envelope, so any difference in what these tests observe comes from sealing alone.
#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default)]
struct SealedVolume;

impl OperatorMetadata for SealedVolume {
	const NAME: &'static str = "sealed_volume";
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
			name: "volume",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "volume",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for SealedVolume {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = VolumeAccumulator;
	type Output = VolumeOut;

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
		ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(String, f64)>>, SdkError> {
		TestVolume.extract(ctx, cols, rows)
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> VolumeAccumulator {
		VolumeAccumulator::default()
	}
}

impl Emit for SealedVolume {
	type Kinds = NoRolling;

	fn build_output(&self, group: &String, span: WindowSpan<ByDateTime>, value: &OrdF64) -> Option<VolumeOut> {
		Some(VolumeOut {
			group: group.clone(),
			window_start: span.start.to_order(),
			volume: value.get(),
		})
	}
}

// The non-invertible family: an Update replacing the current minimum with a larger value has
// to raise the window minimum, which a scalar running-min cannot do.

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default, HeapSize)]
struct MinAccumulator {
	values: Multiset<OrdF64>,
}

impl WindowAccumulator for MinAccumulator {
	type Contributions = Vec<OrdF64>;
	type Output = OrdF64;

	fn add(&mut self, contributions: &[OrdF64]) {
		for contribution in contributions {
			self.values.add(*contribution);
		}
	}

	fn remove(&mut self, contributions: &[OrdF64]) {
		for contribution in contributions {
			self.values.remove(contribution);
		}
	}

	fn finalize(&self) -> Option<OrdF64> {
		self.values.min().copied()
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct MinOut {
	group: String,
	window_start: u64,
	min: f64,
}

row!(MinOut {
	group: String,
	window_start: u64,
	min: f64
});

struct TestMin;

impl OperatorMetadata for TestMin {
	const NAME: &'static str = "test_min";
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
			name: "min",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "min",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for TestMin {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = MinAccumulator;
	type Output = MinOut;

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
	) -> Result<Vec<Option<(String, OrdF64)>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(String, OrdF64)>, SdkError> {
						let (Some(group), Some(size)) = (row.utf8("group")?, row.f64("size")?)
						else {
							return Ok(None);
						};
						let Some(size) = OrdF64::new(size) else {
							return Ok(None);
						};
						Ok(Some((group.to_string(), size)))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> MinAccumulator {
		MinAccumulator::default()
	}
}

impl Emit for TestMin {
	type Kinds = NoRolling;

	fn build_output(&self, group: &String, span: WindowSpan<ByDateTime>, value: &OrdF64) -> Option<MinOut> {
		Some(MinOut {
			group: group.clone(),
			window_start: span.start.to_order(),
			min: value.get(),
		})
	}
}

fn input_fields() -> Vec<RowShapeField> {
	vec![
		RowShapeField::unconstrained("group", ValueType::Utf8),
		RowShapeField::unconstrained("slot", ValueType::Uint64),
		RowShapeField::unconstrained("size", ValueType::Float64),
	]
}

fn window_order(millis: u64) -> u64 {
	DateTime::from_millis(millis as i64).to_order()
}

fn input_row(rn: u64, group: &str, slot: u64, size: f64) -> CoreRow {
	// #time is stamped from the same coordinate the fixture buckets on, so these tests assert
	// the same thing before and after the window coordinate moves onto #time. Leaving it
	// unstamped would park every row at the epoch and collapse all windows into one bucket.
	TestOperatorRowBuilder::new(rn)
		.with_values(vec![Value::Utf8(group.into()), Value::Uint64(slot), Value::float64(size)])
		.with_fields(input_fields())
		.with_time(DateTime::from_millis(slot as i64))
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

fn sealed_with() -> ApplyWith {
	ApplyWith {
		window: Some(WindowKind::Tumbling {
			size: WindowSize::Duration(millis(60)),
		}),
		drop: Some(WithSpan::Duration(millis(60))),
		immutable: None,
		forget: None,
	}
}

#[test]
fn single_insert_emits_insert() {
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let out = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1);
	let diff = &out.diffs[0];
	assert_eq!(diff.kind(), DiffType::Insert);
	let r = (&layout, diff.post().expect("post"), 0);
	assert_eq!(read::<String>(r, "group").as_deref(), Some("BTC"));
	assert_eq!(read::<u64>(r, "window_start"), Some(window_order(0)));
	assert_eq!(read::<f64>(r, "volume"), Some(10.0));
}

#[test]
fn update_applies_post_minus_pre_no_double_count() {
	// An update routed as remove(pre)+add(post) lands on 25; folding only post would give 35.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let out = h
		.apply(TestChangeBuilder::new()
			.update(input_row(1, "BTC", 0, 10.0), input_row(1, "BTC", 0, 25.0))
			.build())
		.expect("apply");
	assert_eq!(out.diffs.len(), 1);
	let diff = &out.diffs[0];
	assert_eq!(diff.kind(), DiffType::Update);
	let r = (&layout, diff.post().expect("post"), 0);
	assert_eq!(read::<f64>(r, "volume"), Some(25.0));
}

#[test]
fn two_contributions_then_remove_subtracts_pre() {
	// The diff's pre value is what gets subtracted, so no per-slot key is needed to find the
	// contribution being withdrawn.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 10.0))
			.insert(input_row(2, "BTC", 30, 5.0))
			.build())
		.expect("apply");
	let out = h.apply(TestChangeBuilder::new().remove(input_row(2, "BTC", 30, 5.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1);
	let diff = &out.diffs[0];
	assert_eq!(diff.kind(), DiffType::Update);
	let r = (&layout, diff.post().expect("post"), 0);
	assert_eq!(read::<f64>(r, "volume"), Some(10.0));
}

#[test]
fn remove_clears_window_emits_remove() {
	// The accumulator finalizes to nothing, so the prior value has to come from the engine for
	// the driver to withdraw the stale row instead of leaking it.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1);
	assert_eq!(out.diffs[0].kind(), DiffType::Remove);
	let r = (&layout, out.diffs[0].pre().expect("remove pre"), 0);
	assert_eq!(read::<f64>(r, "volume"), Some(10.0));
}

#[test]
fn an_update_carries_the_published_row_as_its_pre() {
	// A pre equal to the post makes every downstream consumer retract the new value instead of the old one.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 30, 5.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1);
	let diff = &out.diffs[0];
	assert_eq!(diff.kind(), DiffType::Update);
	let pre = (&layout, diff.pre().expect("pre"), 0);
	assert_eq!(read::<f64>(pre, "volume"), Some(10.0));
	let post = (&layout, diff.post().expect("post"), 0);
	assert_eq!(read::<f64>(post, "volume"), Some(15.0));
}

#[test]
fn a_second_update_carries_the_row_of_the_first_update_as_its_pre() {
	// A pre stuck at the insert row would retract a value downstream no longer holds.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 30, 5.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(3, "BTC", 40, 1.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1);
	let diff = &out.diffs[0];
	assert_eq!(diff.kind(), DiffType::Update);
	let pre = (&layout, diff.pre().expect("pre"), 0);
	assert_eq!(read::<f64>(pre, "volume"), Some(15.0));
	let post = (&layout, diff.post().expect("post"), 0);
	assert_eq!(read::<f64>(post, "volume"), Some(16.0));
}

#[test]
fn boundary_slot_belongs_to_next_window() {
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 59, 1.0))
			.insert(input_row(2, "BTC", 60, 1.0))
			.build())
		.expect("apply");
	assert_eq!(out.diffs.len(), 1);
	let post = out.diffs[0].post().expect("post");
	assert_eq!(post.len(), 2);
	assert_eq!(read::<u64>((&layout, post, 0), "window_start"), Some(window_order(0)));
	assert_eq!(read::<u64>((&layout, post, 1), "window_start"), Some(window_order(60)));
}

#[test]
fn late_event_for_sealed_window_dropped() {
	// A window seals once the flow watermark passes start + drop, and a sealed window must
	// refuse further inserts rather than reopen.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SealedVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 180, 5.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(180)).expect("advance flow watermark");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 0, 99.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 0, "insert into a sealed window must be dropped");
}

#[test]
fn a_late_insert_into_a_sealed_window_is_counted_in_the_sample() {
	// A dropped row the sample does not count never reaches system metrics, so late input stays invisible.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SealedVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 180, 5.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(180)).expect("advance flow watermark");
	assert_eq!(
		h.sample().expect("a windowed operator reports a sample").drops.rows_in_sealed_windows,
		Some(0),
		"a windowed operator must report the reason at zero before anything is dropped"
	);

	let _ = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 0, 99.0)).build()).expect("apply");

	assert_eq!(
		h.sample().expect("a windowed operator reports a sample").drops.rows_in_sealed_windows,
		Some(1),
		"the one row dropped into the sealed window must be counted exactly once"
	);
}

#[test]
fn late_event_within_seal_is_accepted() {
	// The boundary is inclusive on the mutable side: at flow watermark == start + drop the
	// window is still open. The flow watermark must be advanced explicitly, or the gate never
	// closes and the assertion would hold under any boundary rule.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SealedVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 120, 5.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(120)).expect("advance flow watermark");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 0, 99.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1, "window 0 is still within its drop at flow watermark 120");
	let post = out.diffs[0].post().expect("post");
	assert_eq!(read::<f64>((&layout, post, 0), "volume"), Some(99.0));
}

#[test]
fn a_gated_driver_admits_a_late_event_while_the_flow_watermark_has_not_moved() {
	// The operator watermark comes from the seal ledger and the flow watermark, not from arrivals, so a
	// flow that has reported no progress has nothing to measure drop against. If this ever
	// starts dropping, the operator watermark is being derived from the batch again.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SealedVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 180, 5.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 0, 99.0)).build()).expect("apply");

	assert_eq!(out.diffs.len(), 1, "with no flow watermark reported, an arbitrarily old window is still open");
	let post = out.diffs[0].post().expect("post");
	assert_eq!(read::<u64>((&layout, post, 0), "window_start"), Some(window_order(0)));
}

#[test]
fn late_event_while_drop_is_open_is_accepted() {
	// while the drop window has not elapsed, a driver must accept an arbitrarily late mutation
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 180, 5.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 0, 99.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1, "ungated drivers accept late inserts");
}

#[test]
fn remove_within_seal_is_applied_and_sealed_remove_is_dropped() {
	// Grace is the single mutability span for every mutation kind, retractions included: a
	// remove is honored while the window is open and dropped once it seals, because the sealed
	// value is final by contract.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SealedVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 10.0))
			.insert(input_row(2, "BTC", 30, 5.0))
			.build())
		.expect("apply");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(3, "BTC", 60, 1.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().remove(input_row(2, "BTC", 30, 5.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1, "retraction within the drop must be honored");
	let diff = &out.diffs[0];
	assert_eq!(diff.kind(), DiffType::Update);
	let r = (&layout, diff.post().expect("post"), 0);
	assert_eq!(read::<f64>(r, "volume"), Some(10.0));

	let _ = h.apply(TestChangeBuilder::new().insert(input_row(4, "BTC", 240, 2.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(240)).expect("advance flow watermark");
	let out = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 0, "retraction of a sealed window must be dropped");
}

#[test]
fn multiple_groups_isolate_state() {
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 10.0))
			.insert(input_row(2, "ETH", 0, 50.0))
			.build())
		.expect("apply");
	assert_eq!(out.diffs.len(), 1);
	let post = out.diffs[0].post().expect("post");
	assert_eq!(post.len(), 2);
	assert_eq!(read::<String>((&layout, post, 0), "group").as_deref(), Some("BTC"));
	assert_eq!(read::<f64>((&layout, post, 0), "volume"), Some(10.0));
	assert_eq!(read::<String>((&layout, post, 1), "group").as_deref(), Some("ETH"));
	assert_eq!(read::<f64>((&layout, post, 1), "volume"), Some(50.0));
}

#[test]
fn minimum_update_replacing_minimum_raises_window_min() {
	// Raising the minimum away is what a running scalar min cannot do; the multiset has to
	// surface the next-smallest value instead.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestMin>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 5.0))
			.insert(input_row(2, "BTC", 10, 8.0))
			.insert(input_row(3, "BTC", 20, 6.0))
			.build())
		.expect("apply");
	let out = h
		.apply(TestChangeBuilder::new()
			.update(input_row(1, "BTC", 0, 5.0), input_row(1, "BTC", 0, 10.0))
			.build())
		.expect("apply");
	assert_eq!(out.diffs.len(), 1);
	let diff = &out.diffs[0];
	assert_eq!(diff.kind(), DiffType::Update);
	let r = (&layout, diff.post().expect("post"), 0);
	assert_eq!(read::<f64>(r, "min"), Some(6.0));
}

#[test]
fn sealing_forgets_window_state_in_the_store() {
	// Sealing has to forget the window's accumulator state, not just gate its mutations;
	// state left behind is only expired by the wall-clock operator-state TTL backstop.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SealedVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let before = h.snapshot_state();
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 240, 2.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(240)).expect("advance flow watermark");
	let after = h.snapshot_state();
	let freed = before.keys().filter(|k| !after.contains_key(*k)).count();
	assert!(freed > 0, "sealing window 0 must remove its accumulator state from the store");

	// Control: reclamation may only come from the seal sweep, never from ordinary apply churn.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let before = h.snapshot_state();
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 240, 2.0)).build()).expect("apply");
	let after = h.snapshot_state();
	assert!(
		before.keys().all(|k| after.contains_key(k)),
		"a window whose drop has not passed must not forget any state"
	);
}

#[test]
fn minimum_remove_duplicate_keeps_value_until_last_removed() {
	// Removing one of two equal values must not evict the value itself from the multiset.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestMin>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 5.0))
			.insert(input_row(2, "BTC", 10, 5.0))
			.insert(input_row(3, "BTC", 20, 9.0))
			.build())
		.expect("apply");
	let out = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 0, 5.0)).build()).expect("apply");
	let r = (&layout, out.diffs[0].post().expect("post"), 0);
	assert_eq!(read::<f64>(r, "min"), Some(5.0), "one occurrence of 5 remains, min stays 5");
}

#[test]
fn create_without_a_window_reports_flow_065() {
	// require_window must refuse a missing window before any row reaches the aggregator
	let Err(err) =
		InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new().with(ApplyWith::default()).build()
	else {
		panic!("create must refuse a missing window");
	};
	assert!(err.to_string().contains("FLOW_065"), "expected FLOW_065, got: {err}");
}

#[test]
fn create_with_the_wrong_window_kind_reports_flow_066() {
	// require_window must refuse a window kind this driver does not support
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
	let Err(err) = InProcessOperatorHarnessBuilder::<PlainDriver<TestVolume>>::new().with(with).build() else {
		panic!("create must refuse an unsupported window kind");
	};
	assert!(err.to_string().contains("FLOW_066"), "expected FLOW_066, got: {err}");
}

#[test]
fn windows_past_the_old_batch_size_are_all_sealed_by_one_seal_fire() {
	// One fire must seal every due window, otherwise each extra round re-reads the backlog it already sealed.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SealedVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	for group in 0..300u64 {
		h.apply(TestChangeBuilder::new().insert(input_row(group + 1, &format!("G{group}"), 0, 1.0)).build())
			.expect("apply");
	}
	let seal_rows = |h: &InProcessOperatorHarness<PlainDriver<SealedVolume>>| {
		h.snapshot_state()
			.keys()
			.filter(|key| {
				OperatorStateKey::decode(key)
					.is_some_and(|key| key.keyspace == KeyspaceId::TUMBLING_SEAL)
			})
			.count()
	};
	assert_eq!(seal_rows(&h), 300, "precondition: one due row per window");

	let fired = h.advance_flow_watermark(DateTime::from_millis(121)).expect("advance flow watermark");

	assert_eq!((fired, seal_rows(&h)), (1, 0), "300 due windows must be sealed by a single fired timer");
}
