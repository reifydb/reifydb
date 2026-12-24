// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, ops::Bound};

use reifydb_codec::row::operator::state::decode_body;
use reifydb_flow_window::{
	accumulator::{MergeAccumulator, WindowAccumulator},
	coord::ByDateTime,
	engine::{
		daba::Merge,
		pane::{PaneEngine, PaneEvents, PaneGroups, PaneSpans, RollingEmit},
		publish::RowPublisher,
	},
	meta::NoKey,
};
use reifydb_macro::operator_state;
use reifydb_model::{
	common::OnEmpty,
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::due::RollingAgeOutKey,
		state::{KeyspaceId, group::GroupId},
	},
	metrics::heap::HeapSize,
	state::{timer::StateStore, typed::SuffixBytes},
};
use reifydb_testing::engine::TestEngine;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{datetime::DateTime, duration::Duration},
};

use crate::{operator::host::TxnHostContext, transaction::tests::FlowTxn};

#[operator_state]
#[derive(Clone, Debug, Default, PartialEq)]
struct Tally {
	n: u64,
	sum: i64,
	raw: Vec<i64>,
}

impl HeapSize for Tally {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowAccumulator for Tally {
	type Contributions = Vec<(u64, i64)>;
	type Output = i64;

	fn add(&mut self, contributions: &[(u64, i64)]) {
		for contribution in contributions {
			self.n += 1;
			self.sum += contribution.1;
			self.raw.push(contribution.1);
		}
	}

	fn remove(&mut self, contributions: &[(u64, i64)]) {
		for contribution in contributions {
			self.n -= 1;
			self.sum -= contribution.1;
			if let Some(at) = self.raw.iter().position(|value| *value == contribution.1) {
				self.raw.remove(at);
			}
		}
	}

	fn finalize(&self) -> Option<i64> {
		(self.n > 0).then_some(self.sum)
	}
}

impl MergeAccumulator for Tally {
	fn merge(&mut self, other: &Self) {
		self.n += other.n;
		self.sum += other.sum;
		self.raw.extend_from_slice(&other.raw);
	}

	fn compact(&mut self) {
		self.raw.clear();
	}
}

type Emits = Vec<RollingEmit<u32, NoKey, i64>>;

fn ms(millis: u64) -> ByDateTime {
	ByDateTime(DateTime::from_millis(i64::try_from(millis).unwrap()))
}

fn span(millis: u64) -> Duration {
	Duration::from_milliseconds(millis as i64).unwrap()
}

fn tally_engine() -> PaneEngine<u32, ByDateTime, Tally> {
	let spans = PaneSpans {
		size: span(60),
		lag: span(0),
		drop: span(0),
		retract: span(0),
	};
	PaneEngine::queue(spans, Merge::of())
}

fn no_empty(_: &i64) -> Result<Option<i64>, ValueError> {
	Ok(None)
}

fn insert_group(engine: &mut PaneEngine<u32, ByDateTime, Tally>, store: &mut dyn StateStore, group: u32, pane: u64) {
	let mut groups: PaneGroups<u32, ByDateTime, (u64, i64)> = BTreeMap::new();
	let mut events = PaneEvents::default();
	events.insert(ms(pane), pane, (pane, 1));
	groups.insert(group, (GroupId::hashed(Hash128(u128::from(group))), events));
	let order: Vec<_> = groups.keys().cloned().collect();
	engine.apply(
		store,
		groups,
		&order,
		None,
		&Tally::default,
		&RowPublisher {
			key: Some(&|_: &u32| Ok(NoKey)),
			finalize: &|_: &u32, _: ByDateTime, t: &Tally| t.finalize(),
			on_empty: OnEmpty::Remove,
			empty: &no_empty,
		},
	)
	.unwrap();
}

fn age_out_queue(store: &mut dyn StateStore) -> Vec<(u64, GroupId)> {
	store.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT, Bound::Unbounded, usize::MAX)
		.unwrap()
		.into_iter()
		.map(|(key, row)| {
			let key = RollingAgeOutKey::from_suffix_bytes(key.as_slice()).expect("an age out key decodes");
			(key.threshold.0, decode_body::<(u32, GroupId)>(&row).unwrap().1)
		})
		.collect()
}

#[test]
fn an_age_out_pops_every_due_row_and_earliest_moves_to_the_next_live_threshold() {
	// A due row left behind ages its window late; an earliest stuck on a popped row wakes empty passes.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut host = TxnHostContext::new(&mut txn, OperatorId(7));
	let mut panes = tally_engine();
	insert_group(&mut panes, &mut host, 1, 1_000);
	insert_group(&mut panes, &mut host, 3, 940);
	insert_group(&mut panes, &mut host, 2, 5_000);
	assert_eq!(age_out_queue(&mut host).len(), 3, "precondition: each group arms one age out row");

	let aged: Emits = panes
		.age_out_due(
			&mut host,
			ms(1_100),
			&RowPublisher {
				key: None,
				finalize: &|_: &u32, _: ByDateTime, t: &Tally| t.finalize(),
				on_empty: OnEmpty::Remove,
				empty: &no_empty,
			},
		)
		.unwrap();

	assert_eq!(aged.len(), 2, "both due windows must age out in one pass");
	let left = age_out_queue(&mut host);
	assert_eq!(left.iter().map(|(_, group)| *group).collect::<Vec<_>>(), vec![GroupId::hashed(Hash128(2))]);
	assert_eq!(panes.earliest_age_out(&mut host).unwrap(), Some(left[0].0));
}
