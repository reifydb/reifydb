// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_codec::{error::DecodeError, writer::Writer};

use crate::{
	error::SdkError,
	flow::port::{
		GuestPort, HostPort, HostPortClient,
		codec::PortEncode,
		dispatch_guest_port, dispatch_host_port,
		message::{GuestTransport, HostTransport},
	},
};

mod allocation;
mod change;
mod conformance;
mod golden;
mod hash;
mod leaf;
mod macro_port;
mod message;
mod mutated;

macro_rules! for_each_leaf {
	($check:ident $(, $argument:expr)?) => {
		for_each_leaf!(@ $check, ($($argument)?),
			(), bool, u32, u64, usize, std::num::NonZeroUsize, String, &'static str, &'static [u8],
			Vec<u8>, Vec<u64>, Option<u64>, std::ops::Bound<u64>, (u64, bool),
			reifydb_model::interface::catalog::flow::OperatorId,
			reifydb_value::value::row_number::RowNumber,
			reifydb_model::key::operator::state::KeyspaceId,
			reifydb_model::key::operator::state::mask::KeyspaceMask,
			reifydb_model::key::operator::state::group::GroupId,
			reifydb_codec::key::encoded::EncodedKey,
			reifydb_model::key::operator::state::GroupStateKey,
			reifydb_codec::row::pod::EncodedPodRow,
			reifydb_model::state::batch::StateBatch,
			reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome,
			reifydb_value::value::datetime::DateTime,
			reifydb_model::state::timer::TimerKind,
			reifydb_model::state::timer::TimerMove,
			reifydb_model::state::timer::ScannedCell,
			crate::flow::operator::timer::Timer<'static>,
			reifydb_value::value::dictionary::DictionaryId,
			reifydb_value::value::Value,
			reifydb_value::value::constraint::TypeConstraint,
			reifydb_value::value::dictionary::DictionaryEntryId,
			crate::flow::operator::view::in_process::DictionaryValues,
			reifydb_value::config::ExtensionParams,
			reifydb_model::operator_with::ApplyWith,
			reifydb_model::common::OperatorClass,
			reifydb_model::interface::flow::OperatorCapability,
			reifydb_model::common::WindowRequirements,
			reifydb_model::metrics::heap::OperatorSample,
			reifydb_codec::row::layout::RowLayout,
			crate::flow::operator::context::Target,
			reifydb_model::interface::change::Diff,
			reifydb_model::interface::change::Change,
			crate::flow::port::RangePage,
			crate::flow::port::EmitDiff,
			crate::flow::port::CallInfo,
			crate::flow::port::DiffDictionaries,
			crate::flow::port::OperatorDescriptor,
			crate::flow::port::PortColumn,
		)
	};
	(@ $check:ident, $arguments:tt, $($leaf:ty),* $(,)?) => {
		$(for_each_leaf!(% $check, $leaf, $arguments);)*
	};
	(% $check:ident, $leaf:ty, ($($argument:expr)?)) => {
		$check::<$leaf>($($argument)?)
	};
}

pub(crate) use for_each_leaf;

pub(crate) struct HostLoopback<'port, P>(pub(crate) &'port mut P);

impl<P> HostTransport for HostLoopback<'_, P>
where
	P: HostPort,
{
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		Ok(dispatch_host_port(self.0, message)?)
	}
}

pub(crate) struct GuestLoopback<P>(pub(crate) P);

impl<P> GuestTransport for GuestLoopback<P>
where
	P: GuestPort,
{
	fn call(&mut self, back: &mut impl HostPort, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		let mut host = HostPortClient {
			transport: HostLoopback(back),
		};
		Ok(dispatch_guest_port(&mut self.0, &mut host, message)?)
	}
}

pub(crate) fn encoded<T>(value: &T) -> Vec<u8>
where
	T: PortEncode + ?Sized,
{
	let mut message = Vec::new();
	value.encode(&mut Writer::new(&mut message)).unwrap();
	message
}

pub(crate) fn invalid<T>(text: &str) -> Result<T, DecodeError> {
	Err(DecodeError::InvalidData(text.to_string()))
}

pub(crate) fn engine_text<T: Debug>(result: Result<T, SdkError>) -> String {
	result.unwrap_err().to_string()
}
