// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroUsize;

use reifydb_codec::{row::layout::RowLayout, writer::Writer};
use reifydb_flow_async::operator::{BoxedHostOperator, TargetedDiffs, host::HostContext};
use reifydb_flow_host::{dispatcher::HostDispatcher, emit::EmitCheck, operator::PortOperator};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion, OperatorClass},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	operator_with::ApplyWith,
};
use reifydb_sdk::flow::{
	operator::{
		MountedOperator, OperatorMetadata,
		binding::context::PortContext,
		column::operator::OperatorColumn,
		parameter::OperatorParameter,
		view::in_process::{InProcessChangeView, InProcessColumnsView},
	},
	port::{
		CallInfo, HostPort, HostPortClient,
		codec::{PortDecode, PortEncode},
		message::decode_all,
		shim::{
			Shim,
			in_process::InProcess,
			loopback::{HostLoopback, Loopback},
		},
	},
};
use reifydb_value::{config::ExtensionParams, error::ValueError, value::datetime::DateTime};

use crate::sdk::laid::LaidRows;

pub const SMALL_PAGE: NonZeroUsize = NonZeroUsize::new(2).unwrap();

pub type LoopbackPort<'port, 'host> = HostPortClient<HostLoopback<'port, HostDispatcher<'host>>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Binding {
	InProcess,
	Loopback {
		page: NonZeroUsize,
	},
}

impl Binding {
	pub const ALL: [Self; 2] = [
		Binding::InProcess,
		Binding::Loopback {
			page: SMALL_PAGE,
		},
	];

	pub fn operator<M>(
		self,
		operator: OperatorId,
		params: &ExtensionParams,
		with: &ApplyWith,
	) -> Result<BoxedHostOperator, ValueError>
	where
		M: MountedOperator + OperatorMetadata + 'static,
	{
		match self {
			Binding::InProcess => operator_over::<M>(InProcess, operator, params, with),
			Binding::Loopback {
				page,
			} => operator_over::<M>(
				Loopback {
					page,
				},
				operator,
				params,
				with,
			),
		}
	}

	pub fn read_change<R>(
		self,
		change: &Change,
		layout: &RowLayout,
		read: impl FnOnce(InProcessChangeView<'_>) -> R,
	) -> R {
		let read = |change: &Change, layout: &RowLayout| {
			read(InProcessChangeView::new(change, layout, &[])
				.expect("the change reads through its layout"))
		};
		match self {
			Binding::InProcess => read(change, layout),
			Binding::Loopback {
				..
			} => read(&crossed(change), &crossed(layout)),
		}
	}

	pub fn read_rows<R>(self, columns: &LaidRows, read: impl FnOnce(&InProcessColumnsView<'_>) -> R) -> R {
		match self {
			Binding::InProcess => read(&InProcessColumnsView::from(columns)),
			Binding::Loopback {
				..
			} => {
				let change = crossed(&Change::from_flow(
					OperatorId(1),
					ChangeVersion::from(CommitVersion(1)),
					vec![Diff::insert(columns.rows().to_vec())],
					DateTime::default(),
				));
				let post = change.diffs[0].post().expect("an insert keeps its post side").to_vec();
				read(&InProcessColumnsView::from(&LaidRows::new(post, crossed(columns.layout()))))
			}
		}
	}
}

fn crossed<T>(value: &T) -> T
where
	T: PortEncode + for<'wire> PortDecode<'wire>,
{
	let mut message = Vec::new();
	value.encode(&mut Writer::new(&mut message)).expect("the value encodes for the port");
	decode_all(&message).expect("the encoded value decodes")
}

pub(crate) fn operator_over<M>(
	shim: impl Shim,
	operator: OperatorId,
	params: &ExtensionParams,
	with: &ApplyWith,
) -> Result<BoxedHostOperator, ValueError>
where
	M: MountedOperator + OperatorMetadata + 'static,
{
	Ok(Box::new(PortOperator::create(shim.guest::<M>(), operator, params, with)?))
}

pub struct Undeclared;

impl OperatorMetadata for Undeclared {
	const NAME: &'static str = "undeclared";
	const VERSION: &'static str = "1.0.0";
	const DESCRIPTION: &'static str = "a guest that declares no columns";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

pub struct Answered<R> {
	pub returned: R,
	pub emitted: Result<TargetedDiffs, ValueError>,
}

impl<R> Answered<R> {
	pub fn accepted(self) -> R {
		self.emitted.expect("the host refuses nothing the guest asked");
		self.returned
	}
}

pub fn in_process_context<M, R>(
	host: &mut dyn HostContext,
	operator: OperatorId,
	class: OperatorClass,
	run: impl FnOnce(&mut PortContext<'_, HostDispatcher<'_>>) -> R,
) -> Answered<R>
where
	M: OperatorMetadata,
{
	let info = call_info(host);
	let output = EmitCheck::declared(M::NAME, &[]);
	let mut dispatcher = HostDispatcher::new(host, operator, class, &output);
	let (returned, finished) = guest_context::<M, _, _>(&mut dispatcher, operator, info, NonZeroUsize::MAX, run);
	Answered {
		returned,
		emitted: finished.and_then(|()| dispatcher.finish()),
	}
}

pub fn loopback_context<M, R>(
	host: &mut dyn HostContext,
	operator: OperatorId,
	class: OperatorClass,
	page: NonZeroUsize,
	run: impl FnOnce(&mut PortContext<'_, LoopbackPort<'_, '_>>) -> R,
) -> Answered<R>
where
	M: OperatorMetadata,
{
	let info = call_info(host);
	let output = EmitCheck::declared(M::NAME, &[]);
	let mut dispatcher = HostDispatcher::new(host, operator, class, &output);
	let mut port = HostPortClient {
		transport: HostLoopback::new(&mut dispatcher),
	};
	let (returned, finished) = guest_context::<M, _, _>(&mut port, operator, info, page, run);
	Answered {
		returned,
		emitted: finished.and_then(|()| dispatcher.finish()),
	}
}

fn guest_context<M, P, R>(
	port: &mut P,
	operator: OperatorId,
	info: CallInfo,
	page: NonZeroUsize,
	run: impl FnOnce(&mut PortContext<'_, P>) -> R,
) -> (R, Result<(), ValueError>)
where
	M: OperatorMetadata,
	P: HostPort,
{
	let mut ctx = PortContext::of::<M>(port, operator, info, page);
	let returned = run(&mut ctx);
	(returned, ctx.finish().map_err(ValueError::from))
}

fn call_info(host: &dyn HostContext) -> CallInfo {
	let place = host.batch_place();
	CallInfo {
		batch_time: host.batch_time(),
		forgets_groups: host.state_forgets_groups(),
		continues: place.continues,
		more: place.more,
	}
}

#[macro_export]
macro_rules! in_context {
	($binding:expr, $host:expr, $operator:expr, $class:expr, $metadata:ty, |$ctx:ident| $body:expr $(,)?) => {
		match $binding {
			$crate::sdk::binding::Binding::InProcess => $crate::sdk::binding::in_process_context::<
				$metadata,
				_,
			>($host, $operator, $class, |$ctx| $body),
			$crate::sdk::binding::Binding::Loopback {
				page,
			} => $crate::sdk::binding::loopback_context::<$metadata, _>(
				$host,
				$operator,
				$class,
				page,
				|$ctx| $body,
			),
		}
	};
}
