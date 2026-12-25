// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::panic::resume_unwind;

use reifydb_sdk::{
	error::SdkError,
	flow::port::{
		GuestPortClient, HostPort, OPERATOR_PORT_ABI_TAG, dispatch_host_port, message::GuestTransport,
		shim::MESSAGE_BYTES_MAX,
	},
};
use reifydb_wasm::{
	guest::{GuestInstance, GuestLimits, GuestModule},
	instructions::Instructions,
	memory_bytes::MemoryBytes,
	module::Trap,
	stack_size::StackSize,
};

const WASM_OPERATOR_FUEL: u64 = 200_000_000_000;
const MEMORY_BYTES_MAX: usize = 4 * MESSAGE_BYTES_MAX;
const STACK_BYTES_MAX: usize = 512 * 1024;

const LIMITS: GuestLimits = GuestLimits {
	instructions: Instructions::new(WASM_OPERATOR_FUEL),
	memory: MemoryBytes::new(MEMORY_BYTES_MAX),
	message: MemoryBytes::new(MESSAGE_BYTES_MAX),
	stack: StackSize::new(STACK_BYTES_MAX),
};

pub struct WasmModule(GuestModule);

impl WasmModule {
	pub fn load(binary: &[u8]) -> Result<Self, SdkError> {
		GuestModule::load(binary, LIMITS).map(Self).map_err(|error| SdkError::Other(error.to_string()))
	}

	pub fn guest(&self) -> Result<GuestPortClient<WasmGuest>, SdkError> {
		let instance =
			self.0.instance(OPERATOR_PORT_ABI_TAG).map_err(|error| SdkError::Other(error.to_string()))?;
		Ok(GuestPortClient {
			transport: WasmGuest(instance),
		})
	}
}

pub struct WasmGuest(GuestInstance);

impl GuestTransport for WasmGuest {
	fn call(&mut self, back: &mut impl HostPort, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		let mut host = |message: &[u8]| {
			dispatch_host_port(back, message).map_err(|error| Trap::Error(error.to_string()))
		};
		self.0.call(&mut host, message).map_err(|trap| match trap {
			Trap::Error(text) => SdkError::Other(text),
			Trap::Panic(text) => resume_unwind(Box::new(text)),
		})
	}
}

#[cfg(test)]
mod tests;
