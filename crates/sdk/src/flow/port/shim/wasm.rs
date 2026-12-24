// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::RefCell,
	num::NonZeroUsize,
	panic::{self, PanicHookInfo},
	ptr,
};

use crate::{
	error::SdkError,
	flow::{
		operator::{MountedOperator, OperatorMetadata, binding::OperatorGuest},
		port::{
			GuestPort, OPERATOR_PORT_ABI_TAG,
			message::HostTransport,
			shim::{MESSAGE_BYTES_MAX, RANGE_PAGE, Shim, answer},
		},
	},
};

#[link(wasm_import_module = "reifydb")]
unsafe extern "C" {
	fn host_call(message: *const u8, len: usize) -> u64;

	#[link_name = "panic"]
	fn host_panic(message: *const u8, len: usize);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Wasm;

impl Shim for Wasm {
	type Guest<M: MountedOperator + OperatorMetadata + 'static> = OperatorGuest<M>;

	fn page(&self) -> NonZeroUsize {
		RANGE_PAGE
	}

	fn guest<M: MountedOperator + OperatorMetadata + 'static>(&self) -> OperatorGuest<M> {
		OperatorGuest::new(self.page())
	}
}

struct Host;

impl HostTransport for Host {
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		// SAFETY: the message is a live slice for the whole call, and the host only reads it.
		let reply = unsafe { host_call(message.as_ptr(), message.len()) };
		let at = ptr::with_exposed_provenance_mut((reply >> u32::BITS) as usize);
		// SAFETY: the host wrote its reply into a buffer it got from `alloc` and hands it over with that
		// length.
		Ok(unsafe { take(at, reply as u32 as usize) }.into_vec())
	}
}

pub fn abi_tag() -> u64 {
	panic::set_hook(Box::new(report));
	OPERATOR_PORT_ABI_TAG
}

fn report(info: &PanicHookInfo<'_>) {
	let message = info.to_string();
	// SAFETY: the message is a live slice for the whole call, and the host only reads it.
	unsafe { host_panic(message.as_ptr(), message.len()) }
}

pub fn alloc(len: usize) -> *mut u8 {
	assert!(len <= MESSAGE_BYTES_MAX, "a message of {len} bytes exceeds the cap of {MESSAGE_BYTES_MAX} bytes");
	Box::into_raw(Box::<[u8]>::new_uninit_slice(len)).cast()
}

/// # Safety
///
/// `message` and `len` are a reply of [`call`] that nobody freed yet.
pub unsafe fn dealloc(message: *mut u8, len: usize) {
	// SAFETY: a reply of `call` is a boxed slice of exactly `len` bytes.
	drop(unsafe { take(message, len) });
}

/// # Safety
///
/// `message` came from [`alloc`] with the same `len`, all its bytes are written, and nobody uses it afterwards.
pub unsafe fn call(guest: &RefCell<impl GuestPort>, message: *mut u8, len: usize) -> u64 {
	// SAFETY: the caller hands over a written buffer of `alloc` with its length.
	let message = unsafe { take(message, len) };
	match answer(&mut *guest.borrow_mut(), Host, &message) {
		Ok(reply) => give(reply.into_boxed_slice()),
		Err(error) => panic!("{error}"),
	}
}

fn give(message: Box<[u8]>) -> u64 {
	let len = message.len() as u64;
	let at = Box::into_raw(message).cast::<u8>().expose_provenance() as u64;
	at << u32::BITS | len
}

/// # Safety
///
/// `message` points to a boxed slice of exactly `len` written bytes that nobody else owns.
unsafe fn take(message: *mut u8, len: usize) -> Box<[u8]> {
	// SAFETY: the caller gives up a boxed slice of this address and length.
	unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(message, len)) }
}
