// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::store::WalkStep;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_engine_impl::{
	engine::EngineInternals,
	vm::{executor::Executor, services::Services},
};
use reifydb_model::{
	interface::catalog::{flow::OperatorId, identity::Identity},
	key::operator::state::{KeyspaceId, range::node_range},
};
use reifydb_runtime::actor::system::ActorSpawner;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{Value, identity::IdentityId};

use super::{AsEngine, TestEngine};
use crate::{auth::AuthServiceFactory, clock::AsSpawner};

impl TestEngine {
	pub fn services(&self) -> Arc<Services> {
		self.inner().services()
	}

	pub fn executor(&self) -> Executor {
		self.inner().executor()
	}
}

pub trait EngineExt: AsEngine {
	fn state_keys(&self, operator: OperatorId, keyspace: Option<KeyspaceId>) -> u64 {
		self.engine()
			.operator_state()
			.walk(node_range(operator), WalkStep::of(1024))
			.map(|row| {
				row.unwrap_or_else(|e| panic!("reading the state of operator {operator} failed: {e}"))
			})
			.filter(|(key, _)| {
				let held = key.keyspace().expect("a stored operator state key names its keyspace");
				keyspace.is_none_or(|wanted| wanted == held)
			})
			.count() as u64
	}

	fn operator_queue_entries(&self, operator: OperatorId, queue: KeyspaceId) -> u64 {
		self.engine().operator_state().operator_queue_snapshot(operator, queue).entries() as u64
	}

	fn find_identity_by_name(&self, name: &str) -> Option<Identity> {
		let engine = self.engine();
		let mut txn = engine.begin_query(IdentityId::root()).unwrap();
		engine.catalog().find_identity_by_name(&mut Transaction::Query(&mut txn), name).unwrap()
	}

	fn find_identity_by_attribute(&self, attribute_name: &str, value: &Value) -> Option<Identity> {
		let engine = self.engine();
		let mut txn = engine.begin_query(IdentityId::root()).unwrap();
		engine.catalog()
			.find_identity_by_attribute_value(&mut Transaction::Query(&mut txn), attribute_name, value)
			.unwrap()
	}

	fn identity_attribute(&self, identity: IdentityId, name: &str) -> Option<Value> {
		let engine = self.engine();
		let mut txn = engine.begin_query(IdentityId::root()).unwrap();
		let catalog = engine.catalog();
		let attribute =
			catalog.find_identity_attribute_by_name(&mut Transaction::Query(&mut txn), name).unwrap()?;
		catalog.find_identity_attribute_values(&mut Transaction::Query(&mut txn), identity)
			.unwrap()
			.into_iter()
			.find(|value| value.attribute == attribute.id)
			.map(|value| value.value)
	}

	fn auth_service_factory(&self) -> AuthServiceFactory {
		AuthServiceFactory::new(self.engine())
	}
}

impl<T: AsEngine + ?Sized> EngineExt for T {}

impl AsSpawner for StandardEngine {
	fn spawner(&self) -> ActorSpawner {
		StandardEngine::spawner(self)
	}
}

impl AsSpawner for TestEngine {
	fn spawner(&self) -> ActorSpawner {
		StandardEngine::spawner(self.inner())
	}
}
