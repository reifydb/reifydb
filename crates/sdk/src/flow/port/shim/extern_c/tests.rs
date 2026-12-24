// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::Cell,
	ffi::c_void,
	mem::{offset_of, size_of_val},
	ptr::{dangling, null, null_mut},
};

use super::{EXTERN_C_OPERATOR_ABI_TAG, ExternCAnswer, ExternCGuest, ExternCHost, ExternCTable};
use crate::{
	common::extern_c::wire::buffer::ExternCBuffer,
	error::SdkError,
	flow::port::{
		GuestPortEcho, HostPort, HostPortClient, OPERATOR_PORT_ABI_TAG, message::HostTransport,
		shim::MESSAGE_BYTES_MAX, tests::engine_text,
	},
};

static BYTES: [u8; 4] = *b"gone";

thread_local! {
	static ANSWER: Cell<(u32, ExternCBuffer)> = const { Cell::new((0, ExternCBuffer::empty())) };
	static FREED: Cell<usize> = const { Cell::new(0) };
}

struct Echoing;

impl ExternCGuest for Echoing {
	type Port = GuestPortEcho;

	fn port() -> GuestPortEcho {
		GuestPortEcho::default()
	}
}

unsafe extern "C" fn scripted_call(_: u64, _: *const u8, _: usize, reply: *mut ExternCBuffer) -> u32 {
	let (status, buffer) = ANSWER.get();
	// SAFETY: the caller passes a reply pointer that is valid for one write.
	unsafe { reply.write(buffer) };
	status
}

unsafe extern "C" fn counted_free(_: ExternCBuffer) {
	FREED.set(FREED.get() + 1);
}

fn scripted_host() -> ExternCHost {
	// SAFETY: both functions accept anything, and the buffers they announce are static or refused unread.
	unsafe { ExternCHost::new(7, scripted_call, counted_free) }
}

fn buffer(ptr: *const u8, len: usize, cap: usize) -> ExternCBuffer {
	ExternCBuffer {
		ptr,
		len,
		cap,
	}
}

fn asked(status: u32, reply: ExternCBuffer) -> (Result<Vec<u8>, SdkError>, usize) {
	ANSWER.set((status, reply));
	FREED.set(0);
	(scripted_host().call(&[1]), FREED.get())
}

fn new_instance(table: &ExternCTable) -> *mut c_void {
	let (mut instance, mut reply) = (null_mut(), ExternCBuffer::empty());
	// SAFETY: both pointers are valid for one write.
	let status = unsafe { (table.new)(&mut instance, &mut reply) };
	// SAFETY: status and reply come from the call above.
	let answer = unsafe { ExternCAnswer::take(status, reply, table.free) };
	assert_eq!(answer.unwrap(), ExternCAnswer::Message(Vec::new()));
	instance
}

fn drop_instance(table: &ExternCTable, instance: *mut c_void) {
	let mut reply = ExternCBuffer::empty();
	// SAFETY: the instance was made by this table and is not used again.
	let status = unsafe { (table.drop)(instance, &mut reply) };
	// SAFETY: status and reply come from the call above.
	let answer = unsafe { ExternCAnswer::take(status, reply, table.free) };
	assert_eq!(answer.unwrap(), ExternCAnswer::Message(Vec::new()));
}

fn told(message: *const u8, length: usize) -> ExternCAnswer {
	let table = ExternCTable::of::<Echoing>();
	let instance = new_instance(&table);
	let mut reply = ExternCBuffer::empty();
	// SAFETY: the instance is live, and the message is static or refused unread.
	let status = unsafe { (table.call)(instance, scripted_host(), message, length, &mut reply) };
	// SAFETY: status and reply come from the call above.
	let answer = unsafe { ExternCAnswer::take(status, reply, table.free) }.unwrap();
	drop_instance(&table, instance);
	answer
}

#[test]
fn the_abi_tag_is_the_first_eight_bytes_and_covers_the_table() {
	// A host reads these bytes before it knows the table, and a changed table with an old tag calls wrong
	// functions.
	let table = ExternCTable::of::<Echoing>();
	assert_eq!((offset_of!(ExternCTable, abi_tag), size_of_val(&table.abi_tag)), (0, 8));
	assert_eq!(table.abi_tag, EXTERN_C_OPERATOR_ABI_TAG);
	assert_ne!(EXTERN_C_OPERATOR_ABI_TAG, OPERATOR_PORT_ABI_TAG);
}

#[test]
fn a_guest_refuses_a_message_it_must_not_read() {
	// The address behind the long message holds nothing, so a guest that reads before it checks crashes.
	let malformed = [0u8, 9];
	for (message, length, reason) in [
		(dangling(), MESSAGE_BYTES_MAX + 1, "of 268435457 bytes is above the limit of 268435456"),
		(null(), 3, "of 3 bytes has no address"),
		(malformed.as_ptr(), 2, "malformed port message"),
	] {
		let ExternCAnswer::Error(text) = told(message, length) else {
			panic!("the guest must answer an error for: {reason}");
		};
		assert!(text.contains(reason), "{text}");
	}
}

#[test]
fn a_guest_refuses_a_host_reply_it_must_not_read() {
	// Each buffer that has an address is freed exactly once, a second free corrupts the allocator of the host.
	let bytes = BYTES.as_ptr();
	assert_eq!(asked(0, buffer(bytes, 4, 4)).0.unwrap(), BYTES);
	for (status, reply, reason, freed) in [
		(0, buffer(dangling(), MESSAGE_BYTES_MAX + 1, usize::MAX), "above the limit of 268435456", 1),
		(0, buffer(bytes, 4, 3), "announces 4 bytes and holds 3", 1),
		(0, ExternCBuffer::empty(), "of 0 bytes has no address", 0),
		(1, buffer(bytes, 4, 4), "gone", 1),
		(2, buffer(bytes, 4, 4), "the host panicked: gone", 1),
		(3, buffer(bytes, 4, 4), "unknown status 3", 1),
	] {
		let (answer, frees) = asked(status, reply);
		let text = engine_text(answer);
		assert!(text.contains(reason), "{reason}: {text}");
		assert_eq!(frees, freed, "{reason}");
	}
}

#[test]
fn a_refused_host_reply_reaches_the_operator_as_an_error_of_its_call() {
	ANSWER.set((0, buffer(BYTES.as_ptr(), 4, 4)));
	let mut host = HostPortClient {
		transport: scripted_host(),
	};
	assert!(engine_text(host.flow_watermark()).contains("unknown status 103"));
}
