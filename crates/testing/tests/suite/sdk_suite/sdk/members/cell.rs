// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::{
	operator::state::{OperatorState, decode},
	pod::EncodedPodRow,
	shape::RowShapeField,
};
use reifydb_flow_window::{
	coord::ByU8, driver::seal_rows_per_fire::SealRowsPerFire, engine::tumbling::home::cell::stored::StoredCell,
	settings::WindowSettings, span::WindowSpan, state::cell_close::CELL_SCAN_PAIRS,
};
use reifydb_model::{
	common::{WindowKind, WindowSize},
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	key::operator::state::{KeyspaceId, OperatorStateKey},
	operator_with::{ApplyWith, MemberWith, Windows, WithSpan},
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Windowed},
		parameter::OperatorParameter,
		view::{ColumnsView, RowView},
		windowed::{
			operator::{Emit, NoRolling, WindowedOperator},
			row::RowDriver,
		},
	},
};
use reifydb_testing::{
	chaos::operator::event::Row as CoreRow,
	sdk::{
		builders::{TestChangeBuilder, TestOperatorRowBuilder, operator_layout},
		in_process::harness::{InProcessOperatorHarness, builder::InProcessOperatorHarnessBuilder},
	},
};
use reifydb_value::{
	config::ExtensionParams,
	value::{Value, datetime::DateTime, value_type::ValueType},
};

use crate::sdk_suite::sdk::members::{
	Probe, SIZES, STATES, VOLUME_COLUMNS, VolumeAccumulator, VolumeOut, group_with, input_fields, input_row,
	members_with, mounted, probe, single_with, tumbling,
};

const DROP: u64 = 2_000;
const NODE: OperatorId = OperatorId(1);
const HOUR_SEALED: u64 = 4_000_000;
const UNEVEN: [u64; 2] = [120_000, 300_000];
const SLOT_SIZES: [u64; 2] = [10, 30];
const SLOT_DROP: u64 = 2;
const SLICED_PAIRS: usize = SealRowsPerFire::MAX.rows() * 3 + 1;
const STOPPED_PAIRS: usize = CELL_SCAN_PAIRS + 44;
const CELLS_CLOSED: i64 = 1;

type InProcessProbe = InProcessOperatorHarness<RowDriver<Probe>>;

type Stored = BTreeMap<(Vec<u8>, u8, Vec<u8>), Vec<u8>>;

enum Step {
	Apply(Change),
	Watermark(u64),
}

fn steps() -> Vec<Step> {
	let change = TestChangeBuilder::new;
	vec![
		Step::Apply(
			change().insert(input_row(1, "BTC", 0, 10.0)).insert(input_row(2, "ETH", 1_500, 5.0)).build(),
		),
		Step::Apply(change().insert(input_row(3, "BTC", 500, 5.0)).build()),
		Step::Apply(change().update(input_row(3, "BTC", 500, 5.0), input_row(3, "BTC", 500, 7.0)).build()),
		Step::Apply(
			change().remove(input_row(1, "BTC", 0, 10.0)).remove(input_row(3, "BTC", 500, 7.0)).build(),
		),
		Step::Apply(change().insert(input_row(4, "BTC", 100, 3.0)).build()),
		Step::Apply(change().insert(input_row(5, "BTC", 9_000, 1.0)).build()),
		Step::Watermark(9_000),
		Step::Apply(change().insert(input_row(6, "BTC", 200, 99.0)).build()),
		Step::Apply(change().insert(input_row(7, "BTC", 250, 1.0)).build()),
		Step::Apply(change().insert(input_row(8, "BTC", 9_500, 2.0)).build()),
		Step::Watermark(200_000),
		Step::Apply(change().insert(input_row(9, "BTC", 300, 1.0)).build()),
		Step::Apply(change().insert(input_row(10, "BTC", 200_500, 4.0)).build()),
		Step::Watermark(HOUR_SEALED),
		Step::Apply(change().insert(input_row(11, "BTC", 500, 1.0)).build()),
		Step::Apply(change().insert(input_row(12, "BTC", 4_000_100, 6.0)).build()),
	]
}

fn stored(harness: &InProcessProbe, operator: OperatorId) -> Stored {
	harness.group_state()
		.iter()
		.filter_map(|(key, value)| {
			let decoded = OperatorStateKey::decode(key)?;
			(decoded.operator == operator).then(|| {
				(
					(decoded.group.as_bytes().to_vec(), decoded.keyspace.0, decoded.suffix),
					value.as_slice().to_vec(),
				)
			})
		})
		.collect()
}

fn held(harness: &InProcessProbe, operator: OperatorId, keyspace: KeyspaceId) -> usize {
	stored(harness, operator).keys().filter(|(_, held, _)| *held == keyspace.0).count()
}

fn without_slots(mut rows: Stored) -> Stored {
	rows.retain(|(_, keyspace, _), _| *keyspace != KeyspaceId::GUEST_ACCUMULATOR.0);
	rows
}

fn slot_rows(rows: Stored) -> Stored {
	rows.into_iter().filter(|((_, keyspace, _), _)| *keyspace == KeyspaceId::GUEST_ACCUMULATOR.0).collect()
}

fn assert_member_keeps_the_single_state(group: &InProcessProbe, state: OperatorId, single: &InProcessProbe) {
	// A member row the single lacks, or a non-slot row the member lacks, means the two states have drifted.
	let member = stored(group, state);
	let alone = stored(single, NODE);
	for (key, value) in &member {
		assert_eq!(alone.get(key), Some(value), "state {}: the member holds a row the single lacks", state.0);
	}
	for (key, value) in without_slots(alone) {
		assert_eq!(
			member.get(&key),
			Some(&value),
			"state {}: the member lacks a row the single keeps",
			state.0
		);
	}
}

fn sections(harness: &InProcessProbe) -> Vec<Vec<(OperatorId, u64, Vec<u8>)>> {
	harness.group_state()
		.iter()
		.filter(|(key, _)| {
			OperatorStateKey::decode(key).is_some_and(|decoded| {
				decoded.operator == NODE && decoded.keyspace == KeyspaceId::GUEST_WINDOW_CELL
			})
		})
		.map(|(_, value)| {
			let cell: StoredCell<VolumeAccumulator> =
				decode(&EncodedPodRow::from(value.clone())).expect("a cell row decodes");
			let cell = cell.into_cell::<ByU8>();
			cell.sections
				.iter()
				.map(|section| {
					let slot = section.slot.encode_state().expect("a section slot encodes");
					(section.member, section.start, slot.as_slice().to_vec())
				})
				.collect()
		})
		.collect()
}

fn cell_bytes(harness: &InProcessProbe) -> usize {
	stored(harness, NODE)
		.iter()
		.filter(|((_, keyspace, _), _)| *keyspace == KeyspaceId::GUEST_WINDOW_CELL.0)
		.map(|(_, value)| value.len())
		.sum()
}

fn insert(harness: &mut InProcessProbe, rn: u64, group: &str, at_ms: u64) -> Vec<Change> {
	let change = TestChangeBuilder::new().insert(input_row(rn, group, at_ms, 1.0)).build();
	harness.apply_members(change).expect("a member node emits per member")
}

fn advance(harness: &mut InProcessProbe, ms: u64) -> usize {
	harness.advance_flow_watermark(DateTime::from_millis(ms as i64)).expect("the due timers fire")
}

#[test]
fn a_group_of_three_writes_one_cell_row_per_pair_and_no_plain_slot_row() {
	// Fails when the group's home falls back to plain rows: each member writes one slot row per window again.
	let mut group = probe(1, group_with(DROP));

	insert(&mut group, 1, "BTC", 0);
	insert(&mut group, 2, "ETH", 1_500);
	insert(&mut group, 3, "BTC", 700);

	assert_eq!(held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL), 2, "one cell row per pair under the node id");
	for state in STATES.into_iter().chain([NODE]) {
		assert_eq!(
			held(&group, state, KeyspaceId::GUEST_ACCUMULATOR),
			0,
			"state id {} must hold no plain slot row",
			state.0
		);
	}
	for state in STATES {
		assert_eq!(
			held(&group, state, KeyspaceId::GUEST_WINDOW_CELL),
			0,
			"a cell lives under the node id only"
		);
	}
}

#[test]
fn a_cell_group_emits_what_three_single_views_emit_through_seal_and_rollover() {
	// Fails when two members share one section: a member publishes another member's total, row or first time.
	let mut group = probe(1, group_with(DROP));
	let mut singles = SIZES.map(|size| probe(1, single_with(size, DROP)));
	let mut compared = 0;

	for (at, step) in steps().into_iter().enumerate() {
		match step {
			Step::Apply(change) => {
				let members =
					group.apply_members(change.clone()).expect("a member node emits per member");
				assert_eq!(members.len(), singles.len());
				for (member, (single, emitted)) in singles.iter_mut().zip(members).enumerate() {
					let alone = single.apply(change.clone()).expect("a single view emits to all");
					assert_eq!(emitted.diffs, alone.diffs, "step {at}, member {member}");
					assert_eq!(emitted.changed_at, alone.changed_at, "step {at}, member {member}");
					compared += alone.diffs.len();
				}
			}
			Step::Watermark(ms) => {
				let closes = group.cell_closes();
				let fired = advance(&mut group, ms) - (group.cell_closes() - closes);
				let alone: usize = singles.iter_mut().map(|single| advance(single, ms)).sum();
				assert_eq!(fired, alone, "step {at}: the group fires the timers its single views fire");
			}
		}
	}
	assert_eq!(compared, 32, "the steps must reach open, update, remove, reopen, late row, seal and rollover");
	for (member, (state, single)) in STATES.into_iter().zip(&singles).enumerate() {
		assert_eq!(
			stored(&group, state),
			without_slots(stored(single, NODE)),
			"member {member} keeps under its id what the single view keeps, less the slot rows"
		);
	}
}

#[test]
fn a_late_row_for_a_window_whose_section_was_dropped_is_refused_and_not_reopened() {
	// Fails when the ledger check is skipped: the dropped window comes back as a new window with a new row.
	let mut group = probe(1, group_with(DROP));
	insert(&mut group, 1, "BTC", 0);
	advance(&mut group, 9_000);
	let cell_at_seal = stored(&group, NODE);

	let dropping = insert(&mut group, 2, "BTC", 200);
	assert!(dropping[0].diffs.is_empty(), "the sealed one second window refuses the late row");
	let cell_after_drop = stored(&group, NODE);
	assert_ne!(cell_after_drop, cell_at_seal, "the load must have dropped the sealed section");

	let late = insert(&mut group, 3, "BTC", 300);
	assert!(late[0].diffs.is_empty(), "the dropped one second window must stay refused");
	assert_eq!(late[1].diffs.len(), 1, "the minute window is still open and takes the row");
	let drops = group.sample().expect("a windowed driver reports a sample").drops;
	assert_eq!(drops.rows_in_sealed_windows, Some(2), "both late rows are counted as refused by the second");
}

#[test]
fn the_longest_members_seal_deletes_the_cell_of_a_pair_with_no_open_window() {
	// Fails when the cell is never deleted: a pair that stops trading keeps its cell row for good.
	let mut group = probe(1, group_with(DROP));
	insert(&mut group, 1, "BTC", 0);
	insert(&mut group, 2, "ETH", 1_500);
	insert(&mut group, 3, "BTC", 3_700_000);
	assert_eq!(held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL), 2);

	advance(&mut group, 200_000);
	assert_eq!(held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL), 2, "the minute's seal deletes no cell");

	advance(&mut group, 3_603_000);
	assert_eq!(
		held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL),
		1,
		"the hour sealed: the cell of the pair that stopped is gone, the trading pair keeps its cell"
	);
	insert(&mut group, 4, "BTC", 3_700_500);
	assert_eq!(held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL), 1);
}

#[test]
fn the_longest_seal_deletes_every_stopped_cell_when_it_takes_many_slices() {
	// Fails when a later slice leaves the shorter members open: the cell is written back and never deleted.
	let mut group = probe(1, group_with(DROP));
	for pair in 0..SLICED_PAIRS {
		insert(&mut group, pair as u64 + 1, &format!("PAIR{pair}"), 0);
	}
	advance(&mut group, 200_000);
	assert_eq!(held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL), SLICED_PAIRS);

	let fired = advance(&mut group, 3_603_000);

	assert!(fired >= 4, "the hour's seal must take one slice per batch of rows, it took {fired}");
	assert_eq!(
		held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL),
		0,
		"every member sealed every window of every pair, so no cell row may remain"
	);
}

#[test]
fn a_shorter_members_seal_makes_the_host_calls_a_single_views_seal_makes() {
	// Fails when every member's seal loads the cell: the group's seal adds a sweep and a write per seal.
	let counted = |with| {
		InProcessOperatorHarnessBuilder::<RowDriver<Probe>>::new()
			.with_node_id(NODE)
			.with_input_layout(operator_layout(input_fields()).expect("the layout builds"))
			.with(with)
			.counting()
			.build()
			.expect("the probe driver mounts")
	};
	let state_calls = |harness: &InProcessProbe| -> BTreeMap<&'static str, usize> {
		let mut calls: BTreeMap<&'static str, usize> = BTreeMap::new();
		for (name, count) in harness.calls() {
			if name.starts_with("state_") || *name == "group_sweep" {
				*calls.entry(name).or_default() += count;
			}
		}
		calls
	};
	let mut group: InProcessProbe = counted(group_with(DROP));
	let mut single: InProcessProbe = counted(single_with(SIZES[0], DROP));
	insert(&mut group, 1, "BTC", 0);
	single.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 1.0)).build()).expect("the single applies");
	let cell = stored(&group, NODE);

	group.clear_calls();
	single.clear_calls();
	assert_eq!(advance(&mut group, 3_500), 1, "the one second member's seal is the only timer due");
	assert_eq!(advance(&mut single, 3_500), 1);

	let mut alone = state_calls(&single);
	let mut grouped = state_calls(&group);
	let slot_removes = alone.remove("state_remove").unwrap_or(0) - grouped.remove("state_remove").unwrap_or(0);
	assert!(slot_removes <= 1, "the single view may remove its one slot row more than the member does");
	assert_eq!(grouped, alone, "a shorter member's seal must add no host call to a single view's seal");
	assert_eq!(stored(&group, NODE), cell, "a shorter member's seal must leave the cell as it was");
}

#[test]
fn a_group_of_one_writes_under_its_member_id_what_a_single_view_writes() {
	// Fails when a group of one is housed in a cell: its slot rows leave the member id for a cell row.
	let mut group = probe(1, members_with(vec![tumbling(SIZES[0])], DROP));
	let mut single = probe(STATES[0].0, single_with(SIZES[0], DROP));
	for (rn, at_ms) in [(1, 0), (2, 500), (3, 1_500), (4, 9_000)] {
		insert(&mut group, rn, "BTC", at_ms);
		single.apply(TestChangeBuilder::new().insert(input_row(rn, "BTC", at_ms, 1.0)).build())
			.expect("the single applies");
	}

	let member = stored(&group, STATES[0]);
	assert_eq!(member, stored(&single, STATES[0]), "a group of one keeps the single view's rows byte for byte");
	assert_eq!(held(&group, STATES[0], KeyspaceId::GUEST_ACCUMULATOR), 3, "one plain slot row per open window");
	assert_eq!(held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL), 0, "a group of one writes no cell");
	assert_eq!(held(&single, STATES[0], KeyspaceId::GUEST_WINDOW_CELL), 0, "a single view writes no cell");
}

fn uneven_group() -> InProcessProbe {
	probe(1, members_with(UNEVEN.into_iter().map(tumbling).collect(), DROP))
}

fn uneven_steps() -> Vec<Step> {
	let change = TestChangeBuilder::new;
	vec![
		Step::Apply(
			change().insert(input_row(1, "BTC", 270_000, 10.0))
				.insert(input_row(2, "ETH", 280_000, 5.0))
				.build(),
		),
		Step::Apply(
			change().update(input_row(1, "BTC", 270_000, 10.0), input_row(1, "BTC", 270_000, 12.0)).build(),
		),
		Step::Apply(change().insert(input_row(3, "BTC", 310_000, 7.0)).build()),
		Step::Watermark(302_500),
		Step::Apply(change().insert(input_row(4, "BTC", 100_000, 99.0)).build()),
		Step::Apply(change().insert(input_row(5, "BTC", 370_000, 1.0)).build()),
		Step::Watermark(362_500),
		Step::Apply(change().insert(input_row(6, "BTC", 350_000, 99.0)).build()),
		Step::Watermark(602_500),
		Step::Apply(change().insert(input_row(7, "BTC", 610_000, 3.0)).build()),
	]
}

#[test]
fn a_window_that_outlives_the_longest_members_window_takes_the_cell_with_it_at_its_seal() {
	// Fails without the outlives rule: the five minute seal came first, so the stopped pair's cell stays for good.
	let mut group = uneven_group();
	insert(&mut group, 1, "BTC", 270_000);

	advance(&mut group, 302_500);
	assert_eq!(
		held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL),
		1,
		"the five minutes sealed while the two minute window from minute four is still open"
	);

	advance(&mut group, 362_500);
	assert_eq!(
		held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL),
		0,
		"both members sealed every window of the pair, so no cell row may remain"
	);
}

#[test]
fn an_uneven_cell_group_emits_what_its_two_single_views_emit_while_the_pair_keeps_trading() {
	// Fails when the outliving window's seal drops an open section: a member loses a total, row or first time.
	let mut group = uneven_group();
	let mut singles = UNEVEN.map(|size| probe(1, single_with(size, DROP)));
	let mut compared = 0;

	for (at, step) in uneven_steps().into_iter().enumerate() {
		match step {
			Step::Apply(change) => {
				let members =
					group.apply_members(change.clone()).expect("a member node emits per member");
				assert_eq!(members.len(), singles.len());
				for (member, (single, emitted)) in singles.iter_mut().zip(members).enumerate() {
					let alone = single.apply(change.clone()).expect("a single view emits to all");
					assert_eq!(emitted.diffs, alone.diffs, "step {at}, member {member}");
					assert_eq!(emitted.changed_at, alone.changed_at, "step {at}, member {member}");
					compared += alone.diffs.len();
				}
			}
			Step::Watermark(ms) => {
				let closes = group.cell_closes();
				let fired = advance(&mut group, ms) - (group.cell_closes() - closes);
				let alone: usize = singles.iter_mut().map(|single| advance(single, ms)).sum();
				assert_eq!(fired, alone, "step {at}: the group fires the timers its single views fire");
			}
		}
	}
	assert_eq!(compared, 11, "the steps must reach open, update, late row, both seals and rollover");
	for (state, single) in STATES.into_iter().zip(&singles) {
		assert_member_keeps_the_single_state(&group, state, single);
	}
	assert_eq!(
		held(&group, NODE, KeyspaceId::GUEST_WINDOW_CELL),
		1,
		"the pair that keeps trading keeps its cell, the pair that stopped has none"
	);
}

struct SlotProbe;

impl OperatorMetadata for SlotProbe {
	const NAME: &'static str = "slot_member_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test fixture";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = VOLUME_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for SlotProbe {
	type Coord = ByU8;
	type GroupKey = String;
	type Accumulator = VolumeAccumulator;
	type Output = VolumeOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, cols: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByU8>>, SdkError> {
		rows.iter()
			.map(|&i| match cols.row(i) {
				Some(row) => Ok(row.u64("slot")?.map(ByU8)),
				None => Ok(None),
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
				let Some(row) = cols.row(i) else {
					return Ok(None);
				};
				let (Some(group), Some(size)) = (row.utf8("group")?, row.f64("size")?) else {
					return Ok(None);
				};
				Ok(Some((group.to_string(), size)))
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByU8>) -> VolumeAccumulator {
		VolumeAccumulator::default()
	}
}

impl Emit for SlotProbe {
	type Kinds = NoRolling;

	fn build_output(&self, group: &String, span: WindowSpan<ByU8>, value: &f64) -> Option<VolumeOut> {
		Some(VolumeOut {
			group: group.clone(),
			window_start: span.start.0,
			volume: *value,
		})
	}
}

fn slot_fields() -> Vec<RowShapeField> {
	vec![
		RowShapeField::of("group", ValueType::Utf8),
		RowShapeField::of("size", ValueType::Float64),
		RowShapeField::of("slot", ValueType::Uint64),
	]
}

fn slot_row(rn: u64, group: &str, slot: u64, size: f64) -> CoreRow {
	TestOperatorRowBuilder::new(rn)
		.with_values(vec![Value::Utf8(group.into()), Value::float64(size), Value::Uint64(slot)])
		.with_fields(slot_fields())
		.build()
}

fn slots(count: u64) -> WindowKind {
	WindowKind::Tumbling {
		size: WindowSize::Slots(count),
	}
}

fn slot_probe(windows: Windows) -> InProcessOperatorHarness<RowDriver<SlotProbe>> {
	let with = ApplyWith {
		windows,
		drop: Some(WithSpan::Slots(SLOT_DROP)),
		forget: None,
	};
	mounted(1, with, slot_fields()).expect("the slot probe driver mounts")
}

fn slot_cells<D>(harness: &InProcessOperatorHarness<D>) -> usize
where
	D: MountedOperator + OperatorMetadata + 'static,
{
	harness.group_state()
		.keys()
		.filter(|key| {
			OperatorStateKey::decode(key).is_some_and(|decoded| {
				decoded.operator == NODE && decoded.keyspace == KeyspaceId::GUEST_WINDOW_CELL
			})
		})
		.count()
}

#[test]
fn a_cell_group_over_slot_windows_equals_its_single_views_and_deletes_the_cell_of_a_pair_that_stopped() {
	// Fails when a group without timers never visits a sealed pair's cell: the pair that stopped keeps its row.
	let members = SLOT_SIZES
		.into_iter()
		.zip(STATES)
		.map(|(size, state)| MemberWith {
			state,
			window: slots(size),
			immutable: None,
		})
		.collect();
	let mut group = slot_probe(Windows::Members(members));
	let mut singles = SLOT_SIZES.map(|size| slot_probe(Windows::Single(slots(size), None)));
	let change = TestChangeBuilder::new;
	let batches = vec![
		change().insert(slot_row(1, "BTC", 3, 10.0)).insert(slot_row(2, "ETH", 4, 5.0)).build(),
		change().update(slot_row(2, "ETH", 4, 5.0), slot_row(2, "ETH", 4, 6.0)).build(),
		change().insert(slot_row(3, "ETH", 12, 1.0)).build(),
		change().insert(slot_row(4, "BTC", 5, 2.0)).build(),
		change().insert(slot_row(5, "ETH", 25, 1.0)).build(),
		change().insert(slot_row(6, "BTC", 6, 99.0)).build(),
		change().insert(slot_row(7, "ETH", 70, 4.0)).build(),
		change().insert(slot_row(8, "BTC", 7, 99.0)).build(),
		change().insert(slot_row(9, "ETH", 71, 1.0)).build(),
	];
	let mut compared = 0;

	for (at, batch) in batches.into_iter().enumerate() {
		let members = group.apply_members(batch.clone()).expect("a member node emits per member");
		assert_eq!(members.len(), singles.len());
		for (member, (single, emitted)) in singles.iter_mut().zip(members).enumerate() {
			let alone = single.apply(batch.clone()).expect("a single view emits to all");
			assert_eq!(emitted.diffs, alone.diffs, "batch {at}, member {member}");
			compared += alone.diffs.len();
		}
		group.advance_flow_watermark(DateTime::from_nanos(CELLS_CLOSED)).expect("the close timer fires");
		match at {
			0..=5 => assert_eq!(slot_cells(&group), 2, "batch {at}: both pairs hold an open window"),
			_ => assert_eq!(
				slot_cells(&group),
				1,
				"batch {at}: every window of the pair that stopped sealed"
			),
		}
	}
	assert_eq!(compared, 15, "the batches must reach open, update, late row, both seals and rollover");
}

#[test]
fn a_commit_that_closes_slot_windows_reads_no_cell_to_delete_it() {
	// Fails when the row that closes the windows also reads their cells: one commit waits for every stopped pair.
	let members = SLOT_SIZES
		.into_iter()
		.zip(STATES)
		.map(|(size, state)| MemberWith {
			state,
			window: slots(size),
			immutable: None,
		})
		.collect();
	let mut group: InProcessOperatorHarness<RowDriver<SlotProbe>> = InProcessOperatorHarnessBuilder::new()
		.with_node_id(NODE)
		.with_input_layout(operator_layout(slot_fields()).expect("the layout builds"))
		.with(ApplyWith {
			windows: Windows::Members(members),
			drop: Some(WithSpan::Slots(SLOT_DROP)),
			forget: None,
		})
		.counting()
		.build()
		.expect("the slot probe driver mounts");
	let mut stopping = TestChangeBuilder::new();
	for pair in 0..STOPPED_PAIRS {
		stopping = stopping.insert(slot_row(pair as u64 + 1, &format!("PAIR{pair}"), 3, 1.0));
	}
	group.apply_members(stopping.build()).expect("the pairs open their windows");
	assert_eq!(slot_cells(&group), STOPPED_PAIRS, "precondition: every pair holds a cell");

	group.clear_calls();
	let closing = TestChangeBuilder::new().insert(slot_row(9_999, "LIVE", 70, 1.0)).build();
	group.apply_members(closing).expect("the row closes the windows of every other pair");

	let swept: Vec<usize> = group
		.calls()
		.windows(2)
		.filter(|calls| calls[1] == ("group_sweep_limit", usize::MAX) && calls[0].1 > 1)
		.map(|calls| calls[0].1)
		.collect();
	assert_eq!(swept, Vec::<usize>::new(), "no sweep without a limit may read the cells of many pairs");
	assert_eq!(slot_cells(&group), STOPPED_PAIRS + 1, "no cell may go before its scan looked inside");
	assert_eq!(
		group.operator_queue_len(KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE),
		STOPPED_PAIRS,
		"every stopped pair must wait in the queue"
	);

	group.advance_flow_watermark(DateTime::from_nanos(CELLS_CLOSED)).expect("the close timer fires");

	assert_eq!(group.cell_closes(), 2, "more pairs than one scan takes must need a second close");
	assert_eq!(slot_cells(&group), 1, "only the pair with an open window keeps its cell");
	assert_eq!(group.operator_queue_len(KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE), 0, "no pair may stay queued");
}

#[test]
fn a_pair_that_keeps_trading_holds_one_section_per_member_and_its_older_windows_as_plain_rows() {
	// Fails when a rollover leaves the older section in the cell: every trade rewrites every unsealed window.
	let mut group = probe(1, group_with(DROP));
	let mut single = probe(STATES[0].0, single_with(SIZES[0], DROP));
	let mut flat = None;

	for window in 0..12u64 {
		let at_ms = window * 1_000 + 500;
		insert(&mut group, window + 1, "BTC", at_ms);
		single.apply(TestChangeBuilder::new().insert(input_row(window + 1, "BTC", at_ms, 1.0)).build())
			.expect("the single applies");

		let cells = sections(&group);
		assert_eq!(cells.len(), 1, "window {window}: the pair keeps one cell row");
		let mut members: Vec<OperatorId> = cells[0].iter().map(|(member, ..)| *member).collect();
		members.sort_unstable();
		assert_eq!(members, STATES, "window {window}: exactly one section per member");
		let bytes = cell_bytes(&group);
		if window > 0 {
			assert_eq!(*flat.get_or_insert(bytes), bytes, "window {window}: the cell row must not grow");
		}
		let moved = slot_rows(stored(&group, STATES[0]));
		assert_eq!(
			moved.len() as u64,
			window,
			"window {window}: every older window of the second is a plain row"
		);
		let alone = slot_rows(stored(&single, STATES[0]));
		for (key, value) in &moved {
			assert_eq!(
				alone.get(key),
				Some(value),
				"window {window}: a moved row equals the single view's row"
			);
		}
	}
}

#[test]
fn a_late_row_for_an_older_window_updates_its_plain_row_and_leaves_the_newer_section_alone() {
	// Fails when a late row enters the cell: it displaces the newer section or forks the older window's state.
	let mut group = probe(1, group_with(DROP));
	let mut single = probe(STATES[0].0, single_with(SIZES[0], DROP));
	for (rn, at_ms) in [(1, 500), (2, 1_500)] {
		insert(&mut group, rn, "BTC", at_ms);
		single.apply(TestChangeBuilder::new().insert(input_row(rn, "BTC", at_ms, 1.0)).build())
			.expect("the single applies");
	}
	let section_of_the_second = |harness: &InProcessProbe| -> Vec<(OperatorId, u64, Vec<u8>)> {
		sections(harness).concat().into_iter().filter(|(member, ..)| *member == STATES[0]).collect()
	};
	let newer = section_of_the_second(&group);
	let before = slot_rows(stored(&group, STATES[0]));
	assert_eq!((newer.len(), before.len()), (1, 1), "the newer window is the section, the older a plain row");

	let late = insert(&mut group, 3, "BTC", 600);
	let alone = single
		.apply(TestChangeBuilder::new().insert(input_row(3, "BTC", 600, 1.0)).build())
		.expect("the single applies");

	assert_eq!(late[0].diffs, alone.diffs, "the late row emits what the single view emits");
	assert!(!alone.diffs.is_empty(), "the older window is admitted and publishes its new total");
	assert_eq!(section_of_the_second(&group), newer, "the newer section must stay as it was");
	let after = slot_rows(stored(&group, STATES[0]));
	assert_eq!(after.len(), 1, "the late row must not open a second plain row");
	assert_ne!(after, before, "the late row must land in the older window's plain row");
	let single_rows = slot_rows(stored(&single, STATES[0]));
	for (key, value) in &after {
		assert_eq!(single_rows.get(key), Some(value), "the plain row must equal the single view's row");
	}
}

#[test]
fn two_members_that_roll_over_in_one_batch_each_write_their_older_window_as_a_plain_row() {
	// Fails when an evicted section is dropped unwritten: an open window loses its total and row number.
	let mut group: InProcessProbe = InProcessOperatorHarnessBuilder::<RowDriver<Probe>>::new()
		.with_node_id(NODE)
		.with_input_layout(operator_layout(input_fields()).expect("the layout builds"))
		.with(group_with(DROP))
		.counting()
		.build()
		.expect("the probe driver mounts");
	insert(&mut group, 1, "BTC", 500);
	group.clear_calls();
	insert(&mut group, 2, "BTC", 60_500);
	let mut calls: BTreeMap<&'static str, usize> = BTreeMap::new();
	for (name, count) in group.calls() {
		if name.starts_with("state_") || name.starts_with("operator_queue_") {
			*calls.entry(name).or_default() += count;
		}
	}

	for (state, size) in STATES.into_iter().zip(SIZES).take(2) {
		let mut single = probe(state.0, single_with(size, DROP));
		single.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 500, 1.0)).build())
			.expect("the single applies");
		assert_eq!(
			slot_rows(stored(&group, state)),
			slot_rows(stored(&single, state)),
			"state {}: the older window is a plain row with the single view's bytes",
			state.0
		);
	}
	assert!(slot_rows(stored(&group, STATES[2])).is_empty(), "the hour did not roll over");
	let cells = sections(&group);
	assert_eq!(cells.len(), 1, "one cell row for the pair");
	assert_eq!(cells[0].len(), 3, "one section per member");
	assert_eq!(
		calls,
		BTreeMap::from([
			("operator_queue_first", 4),
			("operator_queue_push", 2),
			("state_get", 4),
			("state_set", 3)
		]),
		"a rollover batch must add no read of a plain slot row and write the cell once"
	);
}

#[test]
fn a_sealed_section_that_rolls_over_is_dropped_and_never_written_as_a_plain_row() {
	// Fails when a sealed section is moved out: its plain row lands after the forget pass and stays for good.
	let mut group = probe(1, group_with(DROP));
	insert(&mut group, 1, "BTC", 500);
	advance(&mut group, 9_000);

	insert(&mut group, 2, "BTC", 9_500);

	assert!(slot_rows(stored(&group, STATES[0])).is_empty(), "the sealed second must not come back as a plain row");
	let held: Vec<(OperatorId, u64, Vec<u8>)> =
		sections(&group).concat().into_iter().filter(|(member, ..)| *member == STATES[0]).collect();
	assert_eq!(held.len(), 1, "the second keeps its newest window only");
}

fn evicting_steps() -> Vec<Step> {
	let change = TestChangeBuilder::new;
	vec![
		Step::Apply(
			change().insert(input_row(1, "BTC", 500, 10.0)).insert(input_row(2, "ETH", 700, 5.0)).build(),
		),
		Step::Apply(change().update(input_row(1, "BTC", 500, 10.0), input_row(1, "BTC", 500, 12.0)).build()),
		Step::Apply(change().insert(input_row(3, "BTC", 1_500, 7.0)).build()),
		Step::Apply(change().insert(input_row(4, "BTC", 600, 2.0)).build()),
		Step::Apply(change().remove(input_row(4, "BTC", 600, 2.0)).build()),
		Step::Watermark(3_500),
		Step::Apply(change().insert(input_row(5, "BTC", 650, 99.0)).build()),
		Step::Apply(change().insert(input_row(6, "BTC", 1_600, 1.0)).build()),
		Step::Watermark(9_000),
		Step::Apply(change().insert(input_row(7, "BTC", 1_700, 99.0)).build()),
		Step::Apply(change().insert(input_row(8, "BTC", 9_500, 3.0)).build()),
		Step::Apply(change().insert(input_row(9, "BTC", 61_000, 3.0)).build()),
		Step::Apply(change().insert(input_row(10, "BTC", 9_600, 4.0)).build()),
		Step::Watermark(70_000),
		Step::Apply(change().insert(input_row(11, "BTC", 71_000, 1.0)).build()),
	]
}

#[test]
fn a_cell_group_equals_its_single_views_through_rollover_late_rows_and_the_seal_of_moved_windows() {
	// Fails when a moved window loses its row number, first time or total on its way out of the cell.
	let mut group = probe(1, group_with(DROP));
	let mut singles = SIZES.map(|size| probe(1, single_with(size, DROP)));
	let mut compared = 0;

	for (at, step) in evicting_steps().into_iter().enumerate() {
		match step {
			Step::Apply(change) => {
				let members =
					group.apply_members(change.clone()).expect("a member node emits per member");
				assert_eq!(members.len(), singles.len());
				for (member, (single, emitted)) in singles.iter_mut().zip(members).enumerate() {
					let alone = single.apply(change.clone()).expect("a single view emits to all");
					assert_eq!(emitted.diffs, alone.diffs, "step {at}, member {member}");
					assert_eq!(emitted.changed_at, alone.changed_at, "step {at}, member {member}");
					compared += alone.diffs.len();
				}
			}
			Step::Watermark(ms) => {
				let fired = advance(&mut group, ms);
				let alone: usize = singles.iter_mut().map(|single| advance(single, ms)).sum();
				assert_eq!(fired, alone, "step {at}: the group fires the timers its single views fire");
			}
		}
	}
	assert_eq!(compared, 34, "the steps must reach rollover, late rows into moved windows, both seals and reopen");
	for (state, single) in STATES.into_iter().zip(&singles) {
		assert_member_keeps_the_single_state(&group, state, single);
	}
}
