// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow_window::{
	coord::ByDateTime,
	driver::runner::WindowRunner,
	engine::{WindowReindex, config::WindowEngineConfig, tumbling::TumblingEngine},
	factory::coord::event_coord_at_millis,
	state::seal::ledger::FiredAt,
	timer::Timer,
};
use reifydb_model::{
	interface::catalog::flow::OperatorId, key::operator::state::group::GroupId, metrics::scan::PageRequests,
	state::timer::TimerKind,
};
use reifydb_store_operator::api::Flush;
use reifydb_testing::engine::TestEngine;
use reifydb_value::{
	factory::time::{at_millis, millis},
	util::hash::Hash128,
};

use super::SumAccumulator;
use crate::{
	operator::host::TxnHostContext,
	transaction::{FlowTransaction, substrate::tests::persist, tests::FlowTxn},
};

const WINDOW: u64 = 60;
const SEAL_SPAN: u64 = 1_000;

type Engine = TumblingEngine<u32, ByDateTime, SumAccumulator>;

fn pair(due_batch: usize) -> (WindowRunner<ByDateTime>, Engine) {
	let config = WindowEngineConfig::builder().due_batch(due_batch).build();
	let runner = WindowRunner::new(OperatorId(1), millis(WINDOW), None, Some(millis(SEAL_SPAN)), &config);
	(runner, Engine::new(config))
}

fn seal_timer(window_start: u64) -> Timer {
	Timer {
		due: at_millis(i64::try_from(window_start + SEAL_SPAN + 1).expect("test instant fits in i64")),
		kind: TimerKind::Seal,
		key: EncodedKey::new(Vec::new()),
	}
}

fn pages_for_a_seal_burst(windows: u32) -> u64 {
	let test_engine = TestEngine::new();
	let (mut runner, mut engine) = pair(256);
	let groups: Vec<u32> = (0..windows).collect();
	let entries: Vec<WindowReindex<'_, u32, ByDateTime>> = groups
		.iter()
		.map(|group| WindowReindex {
			group,
			window_start: event_coord_at_millis(0),
			id: GroupId::window(Hash128(u128::from(*group)), 0),
			prior: None,
			new: Some(0),
		})
		.collect();
	let mut seed = test_engine.flow_txn().deferred();
	engine.reindex_windows(&mut TxnHostContext::new(&mut seed, OperatorId(1)), &entries).expect("reindex");
	persist(&test_engine.inner().operator_state(), &seed.take_pending());
	test_engine.inner().operator_state().flush_all();

	let mut txn = test_engine.flow_txn().deferred();
	let mut host = TxnHostContext::new(&mut txn, OperatorId(1));
	let before = PageRequests::sample();
	let mut fires = 0u32;
	loop {
		runner.on_timer(&mut engine, &mut host, TimerKind::Seal, FiredAt::of(&seal_timer(0))).expect("timer");
		fires += 1;
		assert!(fires <= windows, "a fire must seal at least one window");
		if engine.earliest_seal(&mut host).expect("earliest").is_none() {
			break;
		}
	}
	before.since()
}

#[test]
fn a_seal_burst_on_the_real_store_asks_for_pages_in_line_with_its_windows() {
	let small = pages_for_a_seal_burst(4_096);
	let large = pages_for_a_seal_burst(16_384);

	assert!(large <= small * 4, "4,096 windows asked for {small} pages, 16,384 for {large}");
}
