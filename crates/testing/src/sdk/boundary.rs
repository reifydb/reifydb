// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, num::NonZeroUsize};

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow_async::operator::BoxedHostOperator;
use reifydb_flow_host::{operator::PortOperator, shim::extern_c::ExternC};
use reifydb_model::{
	common::{OperatorClass, WindowNeeds, WindowRequirements, WindowSizeDomain},
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
};
use reifydb_sdk::{
	error::SdkError,
	flow::{
		operator::{MountedOperator, OperatorMetadata, context::Target, timer::Timer},
		port::{
			CallInfo, DiffDictionaries, EmitDiff, GuestPort, GuestPortClient, HostPort, OperatorDescriptor,
			shim::{
				RANGE_PAGE, Shim,
				extern_c::{ExternCGuest, ExternCTable},
				in_process::InProcess,
				loopback::{Loopback, over_bytes},
			},
		},
	},
};
use reifydb_value::{config::ExtensionParams, error::ValueError};

use crate::sdk::binding::{SMALL_PAGE, operator_over};

const LOOPBACK: Loopback = Loopback {
	page: SMALL_PAGE,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Boundary {
	InProcess,
	Loopback,
	ExternC,
}

impl Boundary {
	pub const ALL: [Self; 3] = [Boundary::InProcess, Boundary::Loopback, Boundary::ExternC];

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
			Boundary::InProcess => operator_over::<M>(InProcess, operator, params, with),
			Boundary::Loopback => operator_over::<M>(LOOPBACK, operator, params, with),
			Boundary::ExternC => operator_over::<M>(OverExternC, operator, params, with),
		}
	}

	pub fn echo(self, operator: OperatorId) -> BoxedHostOperator {
		match self {
			Boundary::InProcess => echoed(RawEcho, operator),
			Boundary::Loopback => echoed(over_bytes(RawEcho), operator),
			Boundary::ExternC => echoed(over_table(&ExternCTable::of::<RawEcho>()), operator),
		}
	}
}

fn echoed(guest: impl GuestPort + Send + 'static, operator: OperatorId) -> BoxedHostOperator {
	let params = ExtensionParams::new("raw_echo", HashMap::new());
	Box::new(PortOperator::create(guest, operator, &params, &ApplyWith::default()).expect("the echo creates"))
}

fn over_table(table: &ExternCTable) -> GuestPortClient<ExternC> {
	GuestPortClient {
		// SAFETY: every caller passes a table of this binary, so its functions stay loaded.
		transport: unsafe { ExternC::new(table) }.expect("a guest of this build opens over extern-C"),
	}
}

pub fn described<M>() -> [OperatorDescriptor; 3]
where
	M: MountedOperator + OperatorMetadata + 'static,
{
	[InProcess.guest::<M>().describe(), LOOPBACK.guest::<M>().describe(), OverExternC.guest::<M>().describe()]
		.map(|described| described.expect("a guest describes itself"))
}

struct OverExternC;

impl Shim for OverExternC {
	type Guest<M: MountedOperator + OperatorMetadata + 'static> = GuestPortClient<ExternC>;

	fn page(&self) -> NonZeroUsize {
		RANGE_PAGE
	}

	fn guest<M: MountedOperator + OperatorMetadata + 'static>(&self) -> GuestPortClient<ExternC> {
		over_table(&ExternCTable::of::<M>())
	}
}

struct RawEcho;

impl ExternCGuest for RawEcho {
	type Port = Self;

	fn port() -> Self {
		Self
	}
}

impl GuestPort for RawEcho {
	fn describe(&mut self) -> Result<OperatorDescriptor, SdkError> {
		Ok(OperatorDescriptor {
			name: "raw_echo".to_string(),
			version: "1.0.0".to_string(),
			description: "emits every diff exactly as it arrived".to_string(),
			parameters: Vec::new(),
			input: Vec::new(),
			output: Vec::new(),
			capabilities: OperatorCapability::STANDARD.to_vec(),
			class: OperatorClass::Nostate,
			window: WindowRequirements {
				takes_window: false,
				kinds: &[],
				domain: WindowSizeDomain::Time,
				needs: WindowNeeds::NONE,
			},
		})
	}

	fn create(&mut self, _: OperatorId, _: &ExtensionParams, _: &ApplyWith) -> Result<(), SdkError> {
		Ok(())
	}

	fn bind(&mut self, _: &RowLayout) -> Result<(), SdkError> {
		Ok(())
	}

	fn apply(
		&mut self,
		host: &mut impl HostPort,
		_: CallInfo,
		change: &Change,
		_: &[DiffDictionaries],
	) -> Result<(), SdkError> {
		for diff in &change.diffs {
			host.emit(EmitDiff {
				target: Target::All,
				diff: diff.clone(),
			})?;
		}
		Ok(())
	}

	fn on_timer(&mut self, _: &mut impl HostPort, _: CallInfo, _: Timer<'_>) -> Result<(), SdkError> {
		Ok(())
	}

	fn sample(&mut self) -> Result<Option<OperatorSample>, SdkError> {
		Ok(None)
	}
}
