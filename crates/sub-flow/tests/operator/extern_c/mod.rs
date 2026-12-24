// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, marker::PhantomData, ops::Index};

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow_async::operator::{HostOperator, apply::ApplyOperator, host::TxnHostContext};
use reifydb_flow_host::{operator::PortOperator, shim::extern_c::ExternC};
use reifydb_model::{
	common::CommitVersion,
	interface::{catalog::flow::OperatorId, change::Change},
	operator_with::ApplyWith,
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_sdk::flow::{
	operator::{MountedOperator, OperatorMetadata},
	port::{GuestPortClient, shim::extern_c::ExternCTable},
};
use reifydb_testing::sdk::{in_process::transaction::TestFlowTransaction, output::single_change};
use reifydb_value::{config::ExtensionParams, error::ValueError};

const OPERATOR: OperatorId = OperatorId(1);

pub fn extern_c_guest<C: MountedOperator + OperatorMetadata + 'static>() -> GuestPortClient<ExternC> {
	// SAFETY: the table is complete and its functions are part of this binary.
	let transport = unsafe { ExternC::new(&ExternCTable::of::<C>()) }.expect("the guest makes its instance");
	GuestPortClient {
		transport,
	}
}

pub struct Harness<C> {
	operator: ApplyOperator,
	txn: TestFlowTransaction,
	history: Vec<Change>,
	_operator: PhantomData<C>,
}

pub struct HarnessBuilder<C> {
	input_layout: Option<RowLayout>,
	_operator: PhantomData<C>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> Harness<C> {
	pub fn builder() -> HarnessBuilder<C> {
		HarnessBuilder {
			input_layout: None,
			_operator: PhantomData,
		}
	}

	pub fn apply(&mut self, change: Change) -> Result<Change, ValueError> {
		let version = change.version;
		let output = self.operator.apply(&mut TxnHostContext::new(&mut self.txn, OPERATOR), change)?;
		let output = single_change(output, OPERATOR, version)?;
		self.history.push(output.clone());
		Ok(output)
	}

	pub fn output_layout(&self) -> RowLayout {
		HostOperator::output_layout(&self.operator)
			.expect("the apply operator builds its output layout")
			.expect("the operator declares its output columns")
	}
}

impl<C: MountedOperator + OperatorMetadata + 'static> HarnessBuilder<C> {
	pub fn with_input_layout(mut self, layout: RowLayout) -> Self {
		self.input_layout = Some(layout);
		self
	}

	pub fn build(self) -> Result<Harness<C>, ValueError> {
		let operator = PortOperator::create(
			extern_c_guest::<C>(),
			OPERATOR,
			&ExtensionParams::new("params", HashMap::new()),
			&ApplyWith::default(),
		)?;
		let schema = operator.output_layout()?.map(|layout| layout.user_layout()).transpose()?;
		Ok(Harness {
			operator: ApplyOperator::new(schema, OPERATOR, Box::new(operator), &ApplyWith::default())?
				.with_input_layout(self.input_layout)
				.with_bound_layouts()?,
			txn: TestFlowTransaction::new(CommitVersion(1), Clock::Mock(MockClock::new(0))),
			history: Vec::new(),
			_operator: PhantomData,
		})
	}
}

impl<C> Index<usize> for Harness<C> {
	type Output = Change;

	fn index(&self, index: usize) -> &Change {
		&self.history[index]
	}
}

mod class;
mod error_abort;
mod member_state;
mod row_number_registry;
mod window_count;
