// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	model::{
		interface::catalog::flow::OperatorId,
		key::operator::{
			keyspace::{KEYSPACES, operator_queue::OPERATOR_QUEUES},
			state::KeyspaceId,
		},
	},
	value::value::duration::Duration,
};
use reifydb_store_operator::api::StateRead;
use reifydb_testing::{db::TestDb, prelude::*};

mod append;
mod join_inner;
mod join_inner_latest;
mod join_inner_snapshot;
mod join_inner_snapshot_latest;
mod join_left;
mod join_left_latest;
mod join_left_snapshot;
mod join_left_snapshot_latest;
mod window_group;
mod window_tumbling;
mod window_tumbling_carry_guest;
mod window_tumbling_guest;

#[derive(Clone, Copy)]
pub enum State {
	Everywhere(KeyspaceId),
	Operator(u64),
	PerGroup(u64),
}

pub fn state_keys(db: &TestDb, state: State) -> u64 {
	// The schema, the counter and the ledger are the operator's own bookkeeping, so the rest must be per group.
	let bookkeeping = [KeyspaceId::JOIN_SCHEMA, KeyspaceId::NODE_COUNTER, KeyspaceId::SEAL_LEDGER];
	match state {
		State::Everywhere(keyspace) => {
			operators(db).into_iter().map(|operator| db.state_keys(operator, Some(keyspace))).sum()
		}
		State::Operator(operator) => db.state_keys(OperatorId(operator), None),
		State::PerGroup(operator) => {
			let operator = OperatorId(operator);
			let kept: u64 =
				bookkeeping.iter().map(|keyspace| db.state_keys(operator, Some(*keyspace))).sum();
			db.state_keys(operator, None) - kept
		}
	}
}

pub fn await_state_keys(db: &TestDb, state: State, want: u64, timeout: Duration) -> u64 {
	db.await_value(want, timeout, || state_keys(db, state))
}

pub fn surface_of(db: &TestDb, operator: u64) -> Vec<(&'static str, u64)> {
	let mut held: Vec<(&'static str, u64)> = KEYSPACES
		.iter()
		.map(|keyspace| (keyspace.name, db.state_keys(OperatorId(operator), Some(keyspace.id))))
		.chain(OPERATOR_QUEUES
			.iter()
			.map(|queue| (queue.name, db.operator_queue_entries(OperatorId(operator), queue.id))))
		.filter(|(_, keys)| *keys > 0)
		.collect();
	held.sort_unstable();
	held
}

pub fn surface(db: &TestDb) -> Vec<(u64, Vec<(&'static str, u64)>)> {
	operators(db).into_iter().map(|operator| (operator.0, surface_of(db, operator.0))).collect()
}

fn operators(db: &TestDb) -> Vec<OperatorId> {
	db.engine().operator_state().stored_operators().expect("the operator store lists its operators")
}
