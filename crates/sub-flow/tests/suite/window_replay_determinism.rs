// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Replay determinism for the window operator: the same input rows must produce the same emitted
//! diffs, the same armed seal timers, and the same persisted state no matter what the wall clock
//! reads. Each pair of runs below differs only in its mock clock, so any divergence is a clock
//! read leaking into sealing decisions or state bytes.

use std::sync::Arc;

use reifydb_codec::{key::encoded::EncodedKey, row::layout::RowLayout};
use reifydb_flow::context::FlowContext;
use reifydb_flow_async::operator::window::operator::{WindowConfig, WindowOperator};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	common::{WindowKind, WindowSize},
	interface::catalog::flow::OperatorId,
	key::operator::state::OperatorStateKey,
	state::timer::TimerKind,
};
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_expression_compile::expression::parse_expression;
use reifydb_testing::{
	flow::{generator, harness::Harness},
	sdk::{builders::row_layout, in_process::harness::ArmedTimer},
};
use reifydb_value::{
	factory::time::at_millis,
	value::{duration::Duration, row_number::RowNumber},
};

const SUBJECT: OperatorId = OperatorId(1);
const GROUP: i32 = 1;

// A plausible live wall clock and a replay wall clock over a century later. The row times below
// sit far from both, so neither run can pass by the clock happening to agree with the data.
const CLOCK_LIVE_MS: u64 = 1_000_000_000;
const CLOCK_REPLAY_MS: u64 = 4_102_444_800_000;

fn routines() -> Routines {
	let b = Routines::builder();
	let b = in_process_functions_default(b);
	let b = in_process_procedures_default(b);
	b.configure()
}

fn harness(kind: WindowKind, clock_ms: u64) -> Harness<WindowOperator> {
	Harness::with_engine(move |engine, runtime| {
		engine.mock_clock().set_millis(clock_ms);
		WindowOperator::new(WindowConfig {
			parent_layout: Some(input().user_layout().unwrap()),
			operator: SUBJECT,
			kind,
			group_by: parse_expression("g").expect("group_by parses"),
			aggregations: parse_expression("total: math::sum(v)").expect("aggregation parses"),
			runtime_context: runtime,
			routines: routines(),
			drop: None,
			immutable: None,
			ctx: Arc::new(FlowContext::default()),
		})
		.expect("the window operator must build")
		.with_input_layout(Some(input()))
	})
}

fn input() -> RowLayout {
	row_layout(&generator::shape()).expect("the generator shape has a layout")
}

/// What one run leaves behind: every state key, the value bytes of every data-keyspace row (the
/// rows the operator itself writes; identity rows carry substrate bookkeeping stamps and are
/// compared by key only), and the armed timers.
struct Snapshot {
	keys: Vec<Vec<u8>>,
	data_values: Vec<(Vec<u8>, Vec<u8>)>,
	armed_timers: Vec<ArmedTimer>,
}

fn snapshot(h: &mut Harness<WindowOperator>) -> Snapshot {
	let mut keys = Vec::new();
	let mut data_values = Vec::new();
	for (key, row) in h.state_items().expect("the state range reads") {
		keys.push(key.to_vec());
		let Some(keyspace) = OperatorStateKey::decode(&key).map(|state| state.keyspace) else {
			continue;
		};
		if keyspace.is_data() {
			data_values.push((key.to_vec(), row.to_vec()));
		}
	}
	Snapshot {
		keys,
		data_values,
		armed_timers: h.armed_timers().expect("the timer wheel reads"),
	}
}

fn drive_sealing(clock_ms: u64) -> (Vec<String>, Snapshot) {
	let kind = WindowKind::Tumbling {
		size: WindowSize::Duration(Duration::from_seconds(2).expect("representable")),
	};
	let mut h = harness(kind, clock_ms);
	let mut emitted = Vec::new();
	emitted.push(format!(
		"{:?}",
		h.apply(generator::insert(vec![
			generator::row(RowNumber(1), GROUP, 5, at_millis(1_000)),
			generator::row(RowNumber(2), GROUP, 7, at_millis(1_500)),
		]))
		.expect("the first bucket applies")
	));
	emitted.push(format!(
		"{:?}",
		h.apply(generator::insert(vec![generator::row(RowNumber(3), GROUP, 9, at_millis(10_000))]))
			.expect("the second bucket applies")
	));
	emitted.push(format!(
		"{:?}",
		h.on_timer(Timer {
			due: at_millis(10_000),
			kind: TimerKind::Seal,
			key: EncodedKey::new(Vec::new()),
		})
		.expect("the seal fires")
	));
	let snap = snapshot(&mut h);
	(emitted, snap)
}

#[test]
fn sealing_is_identical_under_wildly_different_wall_clocks() {
	// The replay-determinism contract for a time-based window: two runs over the same rows, one
	// with a live clock and one replaying a century later, must arm the same seal timers at the
	// same data-derived instants, emit the same diffs, and leave the same state. A clock-derived
	// seal instant shows up as an armed timer mismatch; a clock stamped into accumulators, meta,
	// or the seal ledger shows up in the data-keyspace bytes.
	let (live_emitted, live) = drive_sealing(CLOCK_LIVE_MS);
	let (replay_emitted, replay) = drive_sealing(CLOCK_REPLAY_MS);

	assert!(!live.armed_timers.is_empty(), "no seal timer was armed, so this run proves nothing about seal timing");
	assert!(!live.data_values.is_empty(), "no data-keyspace state survived, so the byte comparison is vacuous");
	assert_eq!(live_emitted, replay_emitted, "the emitted diffs must not depend on the wall clock");
	assert_eq!(live.keys, replay.keys, "the state keys must derive from row time, not the clock");
	assert_eq!(
		live.armed_timers, replay.armed_timers,
		"the armed timer instants must derive from row time, not the clock"
	);
	assert_eq!(
		live.data_values, replay.data_values,
		"the persisted window state must be byte-identical across replays"
	);
}
