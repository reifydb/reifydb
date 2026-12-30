// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::Cell, collections::HashMap};

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow_async::operator::{HostOperator, host::TxnHostContext};
use reifydb_flow_host::{operator::PortOperator, shim::extern_c::ExternC};
use reifydb_model::{
	common::OperatorClass,
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	key::operator::state::range::unmanaged_key,
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
};
use reifydb_sdk::{
	error::SdkError,
	flow::{
		operator::{
			OperatorMetadata, UnmanagedMount, UnmanagedOperator,
			column::operator::OperatorColumn,
			context::{ClassState, GuestContext, Unmanaged},
			parameter::OperatorParameter,
			timer::Timer,
			view::ChangeView,
		},
		port::{CallInfo, DiffDictionaries, GuestPort, GuestPortClient, HostPort, OperatorDescriptor},
	},
};
use reifydb_testing::{
	engine::TestEngine,
	sdk::{
		builders::row_layout,
		operator::{change::trigger, transaction::FlowTxn},
	},
};
use reifydb_value::config::ExtensionParams;

use super::extern_c_guest;

thread_local! {
	static WRITE_ACCEPTED: Cell<Option<bool>> = const { Cell::new(None) };
}

struct WriteProbe;

impl OperatorMetadata for WriteProbe {
	const NAME: &'static str = "write_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "Writes one unmanaged key and records whether the host took it";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl UnmanagedOperator for WriteProbe {
	const UNMANAGED_BECAUSE: &'static str = "test operator";
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(WriteProbe)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Unmanaged>, _change: impl ChangeView) -> Result<(), SdkError> {
		// A guest error aborts the process at the boundary, so the outcome must travel out of band.
		let key = unmanaged_key(&0u64.to_be_bytes()).expect("an eight byte suffix fits the keyspace");
		let accepted = ctx.state().set(&[(key.clone(), 1i64)]).is_ok();
		WRITE_ACCEPTED.with(|cell| cell.set(Some(accepted)));
		Ok(())
	}
}

struct Declaring {
	class: OperatorClass,
	guest: GuestPortClient<ExternC>,
}

impl GuestPort for Declaring {
	fn describe(&mut self) -> Result<OperatorDescriptor, SdkError> {
		Ok(OperatorDescriptor {
			class: self.class,
			..self.guest.describe()?
		})
	}

	fn create(&mut self, operator: OperatorId, params: &ExtensionParams, with: &ApplyWith) -> Result<(), SdkError> {
		self.guest.create(operator, params, with)
	}

	fn bind(&mut self, input: &RowLayout) -> Result<(), SdkError> {
		self.guest.bind(input)
	}

	fn apply(
		&mut self,
		host: &mut impl HostPort,
		info: CallInfo,
		change: &Change,
		dictionaries: &[DiffDictionaries],
	) -> Result<(), SdkError> {
		self.guest.apply(host, info, change, dictionaries)
	}

	fn on_timer(&mut self, host: &mut impl HostPort, info: CallInfo, timer: Timer<'_>) -> Result<(), SdkError> {
		self.guest.on_timer(host, info, timer)
	}

	fn sample(&mut self) -> Result<Option<OperatorSample>, SdkError> {
		self.guest.sample()
	}
}

#[test]
fn the_declared_class_is_the_one_the_host_state_checks_use() {
	// An operator that checks any class but the declared one lets a guest write keyspaces its class must never
	// reach.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let id = OperatorId(7);

	for (class, expected) in
		[(OperatorClass::Unmanaged, true), (OperatorClass::Managed, false), (OperatorClass::Nostate, false)]
	{
		let guest = Declaring {
			class,
			guest: extern_c_guest::<UnmanagedMount<WriteProbe>>(),
		};
		let params = ExtensionParams::new("params", HashMap::new());
		let mut handle =
			PortOperator::create(guest, id, &params, &ApplyWith::default()).expect("the probe is created");

		let change = trigger();
		let shape = change.diffs[0].post().expect("the trigger inserts")[0].bases()[0].shape().clone();
		let layout = row_layout(&shape).expect("the trigger shape has a layout");
		let output = handle.output_layout().expect("the probe reports its output layout");
		handle.bind_layouts(Some(layout), output).expect("the trigger layout binds");
		let applied = handle.apply(&mut TxnHostContext::new(&mut txn, id), change);

		assert_eq!(
			WRITE_ACCEPTED.with(Cell::take),
			Some(expected),
			"an unmanaged key written under class {class:?}"
		);
		// The probe hides the refusal, so the operator must fail the apply itself.
		assert_eq!(applied.is_ok(), expected, "an apply that wrote an unmanaged key under class {class:?}");
	}
}
