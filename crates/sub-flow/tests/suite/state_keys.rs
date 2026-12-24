// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::operator::{keyspace::KEYSPACES, state::KeyspaceId};
use reifydb_store_operator::api::StateRead;
use reifydb_testing::{db::TestDb, prelude::*};

pub fn keyspace_keys(db: &TestDb, keyspace: &str) -> u64 {
	// An unknown name must panic, otherwise a typo would count zero keys and read as "all freed".
	let wanted: KeyspaceId = KEYSPACES
		.iter()
		.find(|known| known.name == keyspace)
		.unwrap_or_else(|| panic!("no keyspace is called {keyspace}"))
		.id;
	db.engine()
		.operator_state()
		.stored_operators()
		.expect("the operator store lists its operators")
		.into_iter()
		.map(|operator| db.state_keys(operator, Some(wanted)))
		.sum()
}
