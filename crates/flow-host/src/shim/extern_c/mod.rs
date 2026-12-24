// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ffi::c_void, panic::resume_unwind, ptr};

use reifydb_sdk::{
	common::extern_c::wire::buffer::ExternCBuffer,
	error::SdkError,
	flow::port::{
		HostPort, dispatch_host_port,
		message::GuestTransport,
		shim::extern_c::{EXTERN_C_OPERATOR_ABI_TAG, ExternCAnswer, ExternCTable},
	},
};

use crate::shim::extern_c::back::BackCalls;

pub(crate) mod back;

pub struct ExternC {
	table: ExternCTable,
	instance: *mut c_void,
}

// SAFETY: the table only takes guests that are Send, and the instance is reached through &mut self alone.
unsafe impl Send for ExternC {}

impl ExternC {
	/// # Safety
	/// `table` must be aligned for a `u64` and readable for 8 bytes, and for a whole [`ExternCTable`] when these
	/// hold the tag of this host. Its functions must keep their contracts and stay loaded while the value lives.
	pub unsafe fn new(table: *const ExternCTable) -> Result<Self, SdkError> {
		// SAFETY: the caller guarantees the first 8 bytes, whatever the rest of the table looks like.
		let abi_tag = unsafe { table.cast::<u64>().read() };
		if abi_tag != EXTERN_C_OPERATOR_ABI_TAG {
			return Err(SdkError::Other(format!(
				"extern-C operator ABI tag mismatch: plugin reports {abi_tag:#018x}, host expects {EXTERN_C_OPERATOR_ABI_TAG:#018x}"
			)));
		}
		// SAFETY: the tag matches, so the caller guarantees a table of this layout.
		let table = unsafe { table.read() };
		let mut instance = ptr::null_mut();
		let mut reply = ExternCBuffer::empty();
		// SAFETY: instance and reply are valid for one write each.
		let status = unsafe { (table.new)(&mut instance, &mut reply) };
		// SAFETY: status and reply come from the call above and free belongs to the same guest.
		let answer = unsafe { ExternCAnswer::take(status, reply, table.free) };
		answered(answer)?;
		if instance.is_null() {
			return Err(SdkError::Other("an extern-C operator made no instance".to_string()));
		}
		Ok(Self {
			table,
			instance,
		})
	}
}

impl GuestTransport for ExternC {
	fn call(&mut self, back: &mut impl HostPort, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		let mut port = |message: &[u8]| dispatch_host_port(back, message);
		let mut calls = BackCalls::new(&mut port);
		let mut reply = ExternCBuffer::empty();
		let answer = calls.open(|host| {
			// SAFETY: instance lives until self is dropped, and message and reply outlive the call.
			let status = unsafe {
				(self.table.call)(self.instance, host, message.as_ptr(), message.len(), &mut reply)
			};
			// SAFETY: status and reply come from the call above and free belongs to the same guest.
			unsafe { ExternCAnswer::take(status, reply, self.table.free) }
		});
		answered(calls.settle(answer))
	}
}

impl Drop for ExternC {
	fn drop(&mut self) {
		let mut reply = ExternCBuffer::empty();
		// SAFETY: instance was made by this table, no call runs, and self is gone after this.
		let status = unsafe { (self.table.drop)(self.instance, &mut reply) };
		// SAFETY: status and reply come from the call above and free belongs to the same guest.
		let answer = unsafe { ExternCAnswer::take(status, reply, self.table.free) };
		if let Err(error) = answered(answer) {
			panic!("an extern-C operator failed to drop its instance: {error}");
		}
	}
}

fn answered(answer: Result<ExternCAnswer, SdkError>) -> Result<Vec<u8>, SdkError> {
	match answer? {
		ExternCAnswer::Message(message) => Ok(message),
		ExternCAnswer::Error(text) => Err(SdkError::Other(text)),
		ExternCAnswer::Panic(text) => resume_unwind(Box::new(text)),
	}
}

#[cfg(test)]
mod tests;
