// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, marker::PhantomData};

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow_async::transaction::FlowTransaction;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{dictionary::Dictionary, flow::OperatorId},
	operator_with::ApplyWith,
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{MountedOperator, OperatorMetadata},
};
use reifydb_value::value::Value;

use crate::sdk::{
	binding::Binding,
	in_process::{harness::InProcessOperatorHarness, transaction::TestFlowTransaction},
};

pub struct InProcessOperatorHarnessBuilder<C: MountedOperator + OperatorMetadata + 'static> {
	binding: Binding,
	params: HashMap<String, Value>,
	with: ApplyWith,
	operator_id: OperatorId,
	version: CommitVersion,
	clock: Clock,
	dictionaries: Vec<(Dictionary, Vec<Value>)>,
	counting: bool,
	input_layout: Option<RowLayout>,
	_phantom: PhantomData<C>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> Default for InProcessOperatorHarnessBuilder<C> {
	fn default() -> Self {
		Self::new()
	}
}

impl<C: MountedOperator + OperatorMetadata + 'static> InProcessOperatorHarnessBuilder<C> {
	pub fn new() -> Self {
		Self {
			binding: Binding::InProcess,
			params: HashMap::new(),
			with: ApplyWith::default(),
			operator_id: OperatorId(1),
			version: CommitVersion(1),
			clock: Clock::Mock(MockClock::new(0)),
			dictionaries: Vec::new(),
			counting: false,
			input_layout: None,
			_phantom: PhantomData,
		}
	}

	pub fn binding(mut self, binding: Binding) -> Self {
		self.binding = binding;
		self
	}

	pub fn with_clock(mut self, clock: Clock) -> Self {
		self.clock = clock;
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

	pub fn counting(mut self) -> Self {
		self.counting = true;
		self
	}

	pub fn with_input_layout(mut self, layout: RowLayout) -> Self {
		self.input_layout = Some(layout);
		self
	}

	pub fn build(self) -> Result<InProcessOperatorHarness<C>, SdkError> {
		let txn = TestFlowTransaction::new(self.version, self.clock);
		for (dictionary, values) in &self.dictionaries {
			txn.catalog().cache().set_dictionary(dictionary.id, CommitVersion(1), Some(dictionary.clone()));
			txn.dictionary_allocators().intern_batch(dictionary, values)?;
		}

		let operator = InProcessOperatorHarness::<C>::mount_operator(
			self.binding,
			self.operator_id,
			&self.params,
			&self.with,
			self.input_layout.as_ref(),
		)?;

		Ok(InProcessOperatorHarness {
			binding: self.binding,
			operator,
			input_layout: self.input_layout,
			txn,
			params: self.params,
			with: self.with,
			operator_id: self.operator_id,
			history: Vec::new(),
			calls: self.counting.then(Vec::new),
			cell_closes: 0,
			_phantom: PhantomData,
		})
	}
}
