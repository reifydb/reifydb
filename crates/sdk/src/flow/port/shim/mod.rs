// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroUsize;

use crate::flow::{
	operator::{MountedOperator, OperatorMetadata},
	port::{
		GuestPort, HostPortClient, dispatch_guest_port,
		message::{HostTransport, PortError},
	},
};

pub mod extern_c;
pub mod in_process;
#[cfg(any(test, feature = "testing"))]
pub mod loopback;
#[cfg(reifydb_target = "wasm")]
pub mod wasm;

pub const RANGE_PAGE: NonZeroUsize = NonZeroUsize::new(128).unwrap();
pub const MESSAGE_BYTES_MAX: usize = 256 * 1024 * 1024;

pub trait Shim {
	type Guest<M: MountedOperator + OperatorMetadata + 'static>: GuestPort + Send + 'static;

	fn page(&self) -> NonZeroUsize;

	fn guest<M: MountedOperator + OperatorMetadata + 'static>(&self) -> Self::Guest<M>;
}

pub fn answer(guest: &mut impl GuestPort, host: impl HostTransport, message: &[u8]) -> Result<Vec<u8>, PortError> {
	let mut host = HostPortClient {
		transport: host,
	};
	dispatch_guest_port(guest, &mut host, message)
}
