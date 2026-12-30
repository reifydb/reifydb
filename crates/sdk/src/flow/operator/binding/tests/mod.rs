// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroUsize;

use reifydb_model::interface::{catalog::flow::OperatorId, flow::OperatorCapability};
use reifydb_value::value::datetime::DateTime;

use crate::{
	error::SdkError,
	flow::{
		operator::{
			OperatorMetadata,
			binding::context::PortContext,
			column::operator::OperatorColumn,
			context::{GuestContext, GuestState, Windowed},
			parameter::OperatorParameter,
		},
		port::{CallInfo, HostPort},
	},
};

mod calls;
mod emit;
mod guest;
mod host;
mod paging;

const NODE: OperatorId = OperatorId(7);

fn info() -> CallInfo {
	CallInfo {
		batch_time: DateTime::from_nanos(5),
		forgets_groups: false,
		continues: false,
		more: false,
	}
}

fn page(rows: usize) -> NonZeroUsize {
	NonZeroUsize::new(rows).unwrap()
}

struct Plain;

impl OperatorMetadata for Plain {
	const NAME: &'static str = "plain";
	const VERSION: &'static str = "1";
	const DESCRIPTION: &'static str = "declares no columns";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = &[];
}

fn plain<P: HostPort>(port: &mut P, page: NonZeroUsize) -> PortContext<'_, P> {
	PortContext::of::<Plain>(port, NODE, info(), page)
}

fn window_state<'c, P: HostPort>(ctx: &'c mut PortContext<'_, P>) -> impl GuestState + use<'c, P> {
	GuestContext::<Windowed>::window_state(ctx)
}

fn text<T>(result: Result<T, SdkError>) -> String {
	match result {
		Ok(_) => panic!("expected an error"),
		Err(error) => error.to_string(),
	}
}
