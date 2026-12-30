// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, marker::PhantomData, mem, ops::Index, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_catalog_impl::testing_catalog;
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::commit::tracker::WriteTracker;
use reifydb_flow_async::{
	operator::{
		HostOperator,
		apply::{ApplyOperator, engine_forget},
		host::TxnHostContext,
	},
	transaction::{DeferredParams, FlowTransaction, deferred::DeferredTransaction, substrate::FlowSubstrate},
};
use reifydb_model::{
	actors::pending::{Pending, PendingWrite},
	common::CommitVersion,
	delta::RemoveVisibility,
	interface::{
		catalog::{dictionary::Dictionary, flow::OperatorId},
		change::Change,
	},
	operator_with::ApplyWith,
};
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	transaction::TransactionContext,
};
use reifydb_sdk::flow::operator::{MountedOperator, OperatorMetadata};
use reifydb_transaction_api::interceptor::interceptors::Interceptors;
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	value::{Value, datetime::DateTime, duration::Duration},
};

use crate::{
	chaos::operator::event::Row,
	engine::TestEngine,
	flow::harness::persist,
	sdk::{binding::Binding, builders::TestChangeBuilder, output::single_change},
};

pub struct GuestOperatorHarness<C: MountedOperator + OperatorMetadata + 'static> {
	engine: TestEngine,
	operator: ApplyOperator,
	operator_id: OperatorId,
	forget: Option<Duration>,
	version: u64,
	pending: Pending,
	substrate: FlowSubstrate,
	catalog: Catalog,
	history: Vec<Change>,
	_phantom: PhantomData<C>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> GuestOperatorHarness<C> {
	pub fn builder() -> GuestOperatorHarnessBuilder<C> {
		GuestOperatorHarnessBuilder::new()
	}

	fn begin_txn(&mut self) -> DeferredTransaction {
		let query = self
			.engine
			.multi()
			.begin_query(self.engine.multi().generate_transaction_id())
			.expect("begin_query");
		let state_query = self
			.engine
			.multi()
			.begin_query(self.engine.multi().generate_transaction_id())
			.expect("begin_query");
		let mut txn = DeferredTransaction::new(DeferredParams {
			ctx: Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			version: CommitVersion(self.version),
			pending: mem::take(&mut self.pending),
			query: Some(query),
			state_query: Some(state_query),
			catalog: self.catalog.clone(),
			interceptors: Interceptors::new(),
			clock: Clock::Mock(MockClock::from_millis(1000)),
			substrate: self.substrate.clone(),
			lookup: None,
		});
		txn.set_batch_time(Some(DateTime::from_millis(
			i64::try_from(self.version).expect("test batch time fits in i64 millis"),
		)));
		txn
	}

	fn end_txn(&mut self, mut txn: DeferredTransaction) {
		let pending = txn.take_pending();
		let store =
			self.substrate.operators.as_ref().expect("the flow harness is built with an operator store");
		persist(store, &pending);
		let mut rest = Pending::new();
		for (key, write) in pending.rows_ordered() {
			match write {
				PendingWrite::Set(row) => rest.insert(vec![key.clone()], vec![row.clone()]),
				PendingWrite::Remove {
					announce: RemoveVisibility::Announced,
				} => rest.remove(vec![key.clone()]),
				PendingWrite::Remove {
					announce: RemoveVisibility::Unobserved,
				} => rest.remove_unobserved(key.clone()),
				PendingWrite::Remove {
					announce: RemoveVisibility::Silent,
				} => rest.remove_silent(key.clone()),
			}
		}
		self.pending = rest;
		self.version += 1;
	}

	pub fn apply(&mut self, input: Change) -> Result<Change, ValueError> {
		let operator = self.operator_id;
		let version = input.version;
		let mut txn = self.begin_txn();
		let output = {
			let mut host = TxnHostContext::with_forget(&mut txn, operator, self.forget);
			single_change(self.operator.apply(&mut host, input)?, operator, version)?
		};
		self.end_txn(txn);
		self.history.push(output.clone());
		Ok(output)
	}

	pub fn insert(&mut self, row: Row) -> &mut Self {
		let change = TestChangeBuilder::new().insert(row).build();
		self.apply(change).expect("insert failed");
		self
	}

	pub fn update(&mut self, pre: Row, post: Row) -> &mut Self {
		let change = TestChangeBuilder::new().update(pre, post).build();
		self.apply(change).expect("update failed");
		self
	}

	pub fn remove(&mut self, row: Row) -> &mut Self {
		let change = TestChangeBuilder::new().remove(row).build();
		self.apply(change).expect("remove failed");
		self
	}

	pub fn history_len(&self) -> usize {
		self.history.len()
	}

	pub fn last_change(&self) -> Option<&Change> {
		self.history.last()
	}

	pub fn operator_id(&self) -> OperatorId {
		self.operator_id
	}

	pub fn output_layout(&self) -> RowLayout {
		HostOperator::output_layout(&self.operator)
			.expect("the apply operator builds its output layout")
			.expect("the operator declares its output columns")
	}
}

impl<C: MountedOperator + OperatorMetadata + 'static> Index<usize> for GuestOperatorHarness<C> {
	type Output = Change;

	fn index(&self, index: usize) -> &Self::Output {
		&self.history[index]
	}
}

pub struct GuestOperatorHarnessBuilder<C> {
	binding: Binding,
	params: HashMap<String, Value>,
	with: ApplyWith,
	operator_id: OperatorId,
	version: CommitVersion,
	dictionaries: Vec<(Dictionary, Vec<Value>)>,
	input_layout: Option<RowLayout>,
	_phantom: PhantomData<C>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> Default for GuestOperatorHarnessBuilder<C> {
	fn default() -> Self {
		Self::new()
	}
}

impl<C: MountedOperator + OperatorMetadata + 'static> GuestOperatorHarnessBuilder<C> {
	pub fn new() -> Self {
		Self {
			binding: Binding::InProcess,
			params: HashMap::new(),
			with: ApplyWith::default(),
			operator_id: OperatorId(1),
			version: CommitVersion(1),
			dictionaries: Vec::new(),
			input_layout: None,
			_phantom: PhantomData,
		}
	}

	pub fn binding(mut self, binding: Binding) -> Self {
		self.binding = binding;
		self
	}

	pub fn with_params<I, K>(mut self, params: I) -> Self
	where
		I: IntoIterator<Item = (K, Value)>,
		K: Into<String>,
	{
		self.params = params.into_iter().map(|(k, v)| (k.into(), v)).collect();
		self
	}

	pub fn add_param(mut self, key: impl Into<String>, value: Value) -> Self {
		self.params.insert(key.into(), value);
		self
	}

	pub fn with(mut self, with: ApplyWith) -> Self {
		self.with = with;
		self
	}

	pub fn with_node_id(mut self, operator_id: OperatorId) -> Self {
		self.operator_id = operator_id;
		self
	}

	pub fn with_version(mut self, version: CommitVersion) -> Self {
		self.version = version;
		self
	}

	pub fn with_dictionary(mut self, dictionary: Dictionary, values: Vec<Value>) -> Self {
		self.dictionaries.push((dictionary, values));
		self
	}

	pub fn with_input_layout(mut self, layout: RowLayout) -> Self {
		self.input_layout = Some(layout);
		self
	}

	pub fn build(self) -> Result<GuestOperatorHarness<C>, ValueError> {
		let engine = TestEngine::new();
		let mounted = self.binding.operator::<C>(
			self.operator_id,
			&ExtensionParams::new(<C as OperatorMetadata>::NAME, self.params.clone()),
			&self.with,
		)?;
		let layout = mounted.output_layout()?.map(|layout| layout.user_layout()).transpose()?;
		let operator = ApplyOperator::new(layout, self.operator_id, mounted, &self.with)?
			.with_input_layout(self.input_layout)
			.with_bound_layouts()?;

		let allocators = engine.inner().dictionary_allocators();
		let catalog = testing_catalog();
		for (dictionary, values) in &self.dictionaries {
			catalog.cache().set_dictionary(dictionary.id, CommitVersion(1), Some(dictionary.clone()));
			allocators.intern_batch(dictionary, values)?;
		}

		let substrate = FlowSubstrate::with_dictionary(
			allocators,
			engine.inner().operator_state(),
			WriteTracker::detached(),
		);
		Ok(GuestOperatorHarness {
			engine,
			operator,
			operator_id: self.operator_id,
			forget: engine_forget(&self.with),
			version: self.version.0,
			pending: Pending::new(),
			substrate,
			catalog,
			history: Vec::new(),
			_phantom: PhantomData,
		})
	}
}

#[cfg(test)]
mod tests;
