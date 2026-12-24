// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroUsize;

use crate::{
	error::SdkError,
	flow::{
		operator::{MountedOperator, OperatorMetadata, binding::OperatorGuest},
		port::{
			GuestPort, GuestPortClient, HostPort, dispatch_host_port,
			message::{GuestTransport, HostTransport},
			shim::{Shim, answer},
		},
	},
};

pub const HOST_CALLS_MAX: usize = 100_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Loopback {
	pub page: NonZeroUsize,
}

impl Shim for Loopback {
	type Guest<M: MountedOperator + OperatorMetadata + 'static> = GuestPortClient<GuestLoopback<OperatorGuest<M>>>;

	fn page(&self) -> NonZeroUsize {
		self.page
	}

	fn guest<M: MountedOperator + OperatorMetadata + 'static>(&self) -> Self::Guest<M> {
		over_bytes(OperatorGuest::new(self.page))
	}
}

pub fn over_bytes<G: GuestPort>(guest: G) -> GuestPortClient<GuestLoopback<G>> {
	GuestPortClient {
		transport: GuestLoopback(guest),
	}
}

pub struct GuestLoopback<G>(pub G);

impl<G: GuestPort> GuestTransport for GuestLoopback<G> {
	fn call(&mut self, back: &mut impl HostPort, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		Ok(answer(&mut self.0, HostLoopback::new(back), message)?)
	}
}

pub struct HostLoopback<'port, P> {
	port: &'port mut P,
	calls: usize,
}

impl<'port, P> HostLoopback<'port, P> {
	pub fn new(port: &'port mut P) -> Self {
		Self {
			port,
			calls: 0,
		}
	}
}

impl<P: HostPort> HostTransport for HostLoopback<'_, P> {
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		self.calls += 1;
		if self.calls > HOST_CALLS_MAX {
			return Err(SdkError::Other(format!(
				"a guest call made more than {HOST_CALLS_MAX} host calls"
			)));
		}
		Ok(dispatch_host_port(self.port, message)?)
	}
}
