// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	cell::{Cell, RefCell},
	ffi::c_void,
	panic::{AssertUnwindSafe, catch_unwind},
	ptr::{dangling, null},
	thread,
};

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::Change},
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
};
use reifydb_sdk::{
	common::extern_c::wire::buffer::ExternCBuffer,
	error::SdkError,
	flow::{
		operator::timer::Timer,
		port::{
			CallInfo, DiffDictionaries, GuestPort, GuestPortClient, GuestPortEcho, HostPort,
			HostPortClient, HostPortEcho, OperatorDescriptor, dispatch_host_port, guest_port_conformance,
			host_port_conformance,
			message::{GuestTransport, HostTransport, PortError},
			sample::sample,
			shim::{
				MESSAGE_BYTES_MAX,
				extern_c::{
					EXTERN_C_OPERATOR_ABI_TAG, ExternCAnswer, ExternCHost, ExternCTable,
					free_buffer,
				},
			},
		},
	},
};
use reifydb_value::config::ExtensionParams;

use super::{ExternC, back::BackCalls};
use crate::tests::over_extern_c;

const WATERMARK: [u8; 1] = [21];
const DONE: [u8; 2] = [0, 3];
const HOSTILE: ExternCTable = ExternCTable {
	abi_tag: EXTERN_C_OPERATOR_ABI_TAG,
	new: hostile_new,
	call: hostile_call,
	free: counted_free,
	drop: counted_drop,
};

type Script = fn(ExternCHost) -> Reply;

struct Reply {
	status: u32,
	buffer: ExternCBuffer,
}

thread_local! {
	static SCRIPT: Cell<Script> = const { Cell::new(|_| handed(ExternCAnswer::Message(Vec::new()))) };
	static KEPT: Cell<Option<ExternCHost>> = const { Cell::new(None) };
	static FREED: Cell<usize> = const { Cell::new(0) };
	static DROPPED: Cell<usize> = const { Cell::new(0) };
	static SEEN: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

fn handed(answer: ExternCAnswer) -> Reply {
	let mut buffer = ExternCBuffer::empty();
	// SAFETY: buffer is valid for one write and the table of these tests frees it with free_buffer.
	let status = unsafe { answer.hand_over(&mut buffer) };
	Reply {
		status,
		buffer,
	}
}

unsafe extern "C" fn hostile_new(instance: *mut *mut c_void, reply: *mut ExternCBuffer) -> u32 {
	// SAFETY: the host passes two pointers that are valid for one write each.
	unsafe {
		instance.write(dangling::<u8>().cast_mut().cast());
		ExternCAnswer::Message(Vec::new()).hand_over(reply)
	}
}

unsafe extern "C" fn hostile_call(
	_: *mut c_void,
	host: ExternCHost,
	_: *const u8,
	_: usize,
	reply: *mut ExternCBuffer,
) -> u32 {
	let scripted = SCRIPT.get()(host);
	// SAFETY: the host passes a reply pointer that is valid for one write.
	unsafe { reply.write(scripted.buffer) };
	scripted.status
}

unsafe extern "C" fn counted_free(buffer: ExternCBuffer) {
	FREED.set(FREED.get() + 1);
	if buffer.len <= buffer.cap && buffer.len <= MESSAGE_BYTES_MAX {
		// SAFETY: only the sound buffers of these tests are within the limits, and those come from hand_over.
		unsafe { free_buffer(buffer) };
	}
}

unsafe extern "C" fn counted_drop(_: *mut c_void, reply: *mut ExternCBuffer) -> u32 {
	DROPPED.set(DROPPED.get() + 1);
	// SAFETY: the host passes a reply pointer that is valid for one write.
	unsafe { ExternCAnswer::Message(Vec::new()).hand_over(reply) }
}

fn made(table: &ExternCTable) -> Result<ExternC, SdkError> {
	// SAFETY: the table is complete and its functions are part of this binary.
	unsafe { ExternC::new(table) }
}

fn call(script: Script, back: &mut impl HostPort) -> Result<Vec<u8>, SdkError> {
	SCRIPT.set(script);
	made(&HOSTILE).unwrap().call(back, &[1])
}

fn refusal(script: Script) -> String {
	call(script, &mut HostPortEcho::default()).expect_err("the call must fail").to_string()
}

fn panic_text(payload: Box<dyn Any + Send>) -> String {
	*payload.downcast().expect("a guest panic arrives as its text")
}

struct Port {
	call: fn(&mut dyn HostPort) -> Result<(), SdkError>,
	dropped: fn(),
}

impl Default for Port {
	fn default() -> Self {
		Self {
			call: |_| Ok(()),
			dropped: || {},
		}
	}
}

impl Drop for Port {
	fn drop(&mut self) {
		(self.dropped)()
	}
}

impl GuestPort for Port {
	fn describe(&mut self) -> Result<OperatorDescriptor, SdkError> {
		Ok(sample(0))
	}

	fn create(&mut self, _: OperatorId, _: &ExtensionParams, _: &ApplyWith) -> Result<(), SdkError> {
		panic!("create fell over")
	}

	fn bind(&mut self, _: &RowLayout) -> Result<(), SdkError> {
		Ok(())
	}

	fn apply(
		&mut self,
		host: &mut impl HostPort,
		_: CallInfo,
		_: &Change,
		_: &[DiffDictionaries],
	) -> Result<(), SdkError> {
		(self.call)(host)
	}

	fn on_timer(&mut self, _: &mut impl HostPort, _: CallInfo, _: Timer<'_>) -> Result<(), SdkError> {
		Ok(())
	}

	fn sample(&mut self) -> Result<Option<OperatorSample>, SdkError> {
		Ok(None)
	}
}

fn apply(guest: &mut GuestPortClient<ExternC>, back: &mut impl HostPort) -> Result<(), SdkError> {
	guest.apply(back, sample(0), &sample(0), &[])
}

struct Falling(usize);

impl HostTransport for Falling {
	fn call(&mut self, _: &[u8]) -> Result<Vec<u8>, SdkError> {
		self.0 += 1;
		panic!("host fell over in call {}", self.0)
	}
}

#[test]
fn the_guest_port_conforms_through_the_c_functions() {
	guest_port_conformance(over_extern_c(GuestPortEcho::default()));
}

#[test]
fn the_host_port_conforms_through_the_c_functions() {
	let mut echo = HostPortEcho::default();
	let mut port = |message: &[u8]| dispatch_host_port(&mut echo, message);
	BackCalls::new(&mut port).open(|host| {
		host_port_conformance(HostPortClient {
			transport: host,
		})
	});
}

#[test]
fn another_abi_tag_is_refused_before_anything_else_is_read() {
	// Only the tag exists here, a host that reads the table first reads out of bounds.
	let tag = 0x2811_u64;
	// SAFETY: the value is aligned and readable for the 8 bytes of a tag that is not the one of this host.
	let refused = unsafe { ExternC::new((&raw const tag).cast()) }.err().unwrap().to_string();
	let expected = format!("plugin reports 0x0000000000002811, host expects {EXTERN_C_OPERATOR_ABI_TAG:#018x}");
	assert!(refused.contains(&expected), "{refused}");
}

#[test]
fn a_guest_that_makes_no_instance_is_refused() {
	unsafe extern "C" fn nothing(_: *mut *mut c_void, reply: *mut ExternCBuffer) -> u32 {
		// SAFETY: the host passes a reply pointer that is valid for one write.
		unsafe { ExternCAnswer::Message(Vec::new()).hand_over(reply) }
	}
	unsafe extern "C" fn failing(_: *mut *mut c_void, reply: *mut ExternCBuffer) -> u32 {
		// SAFETY: the host passes a reply pointer that is valid for one write.
		unsafe { ExternCAnswer::Error("out of seats".to_string()).hand_over(reply) }
	}
	for (new, reason) in
		[(nothing as unsafe extern "C" fn(_, _) -> _, "made no instance"), (failing, "out of seats")]
	{
		let refused = made(&ExternCTable {
			new,
			..HOSTILE
		});
		let refused =
			refused.err().expect("a value without an instance calls the guest at no address").to_string();
		assert!(refused.contains(reason), "{refused}");
	}
	assert_eq!(DROPPED.get(), 0);
}

#[test]
fn a_reply_with_a_wrong_length_ends_the_call_with_an_error() {
	// The long ones point at nothing, so a host that reads before it checks crashes.
	let scripts: [(Script, &str, usize); 7] = [
		(|_| announced(dangling(), MESSAGE_BYTES_MAX + 1, usize::MAX), "above the limit of 268435456", 1),
		(|_| announced(dangling(), usize::MAX, usize::MAX), "above the limit of 268435456", 1),
		(|_| announced(dangling(), 5, 4), "announces 5 bytes and holds 4", 1),
		(|_| announced(null(), 5, 5), "has no address", 0),
		(|_| announced(null(), 0, 0), "has no address", 0),
		(
			|_| Reply {
				status: 9,
				..handed(ExternCAnswer::Message(vec![1]))
			},
			"unknown status 9",
			1,
		),
		(|_| handed(ExternCAnswer::Error("gave up".to_string())), "gave up", 1),
	];
	for (script, reason, freed) in scripts {
		SCRIPT.set(script);
		let mut guest = made(&HOSTILE).unwrap();
		FREED.set(0);
		let refused = guest.call(&mut HostPortEcho::default(), &[1]).unwrap_err().to_string();
		assert!(refused.contains(reason), "{reason}: {refused}");
		assert_eq!(FREED.get(), freed, "{reason}: a buffer with an address is freed exactly once");
	}
}

fn announced(ptr: *const u8, len: usize, cap: usize) -> Reply {
	Reply {
		status: 0,
		buffer: ExternCBuffer {
			ptr,
			len,
			cap,
		},
	}
}

#[test]
fn a_reply_that_is_cut_or_goes_on_is_malformed() {
	// A reply that decodes from less or more bytes than were sent hides a guest that lost its place.
	let scripts: [Script; 3] = [
		|_| handed(ExternCAnswer::Message(vec![0])),
		|_| handed(ExternCAnswer::Message(DONE.to_vec())),
		|_| handed(ExternCAnswer::Message([&DONE[..], &[0]].concat())),
	];
	let answers = scripts.map(|script| {
		SCRIPT.set(script);
		let mut guest = GuestPortClient {
			transport: made(&HOSTILE).unwrap(),
		};
		apply(&mut guest, &mut HostPortEcho::default()).map_err(|error| error.to_string())
	});
	assert!(answers[0].as_ref().unwrap_err().contains("malformed port message"), "{answers:?}");
	assert_eq!(answers[1], Ok(()));
	assert!(answers[2].as_ref().unwrap_err().contains("malformed port message"), "{answers:?}");
}

#[test]
fn a_refused_back_call_fails_the_call_when_the_guest_swallows_it() {
	// The dispatcher never sees these calls, without the first refusal the operator runs on as if they had worked.
	let swallowed: [(Script, &str); 4] = [
		(|host| swallow(host, &[&[200]]), "malformed port message"),
		(|host| swallow(host, &[&[WATERMARK[0], 0]]), "malformed port message"),
		(|host| swallow(host, &[&[]]), "malformed port message"),
		(|host| swallow(host, &[&WATERMARK, &[200], &WATERMARK, &[]]), "200"),
	];
	for (script, reason) in swallowed {
		let refused = refusal(script);
		assert!(refused.contains(reason), "{reason}: {refused}");
	}
	assert!(call(|host| swallow(host, &[]), &mut HostPortEcho::default()).is_ok());
}

fn swallow(mut host: ExternCHost, messages: &[&[u8]]) -> Reply {
	for message in messages {
		let answer = host.call(message);
		assert_eq!(answer.is_ok(), *message == WATERMARK);
	}
	handed(ExternCAnswer::Message(Vec::new()))
}

#[test]
fn back_calls_the_host_must_not_read_or_send_are_refused() {
	// Without the check on the reply only the guest would know that it was too long, and it may stay silent.
	let mut read = false;
	let mut port = |_: &[u8]| {
		read = true;
		Ok(Vec::new())
	};
	let refused = back(&mut port, |mut host| host.call(vast()).unwrap_err().to_string());
	assert!(refused.contains("above the limit of 268435456"), "{refused}");
	assert!(!read, "the port must not see a message above the limit");

	let mut port = |_: &[u8]| Ok(vec![0; MESSAGE_BYTES_MAX + 1]);
	let refused = back(&mut port, |mut host| host.call(&WATERMARK).unwrap_err().to_string());
	assert!(refused.contains("message of 268435457 bytes is above the limit"), "{refused}");
}

fn vast() -> &'static [u8] {
	static VAST: [u8; MESSAGE_BYTES_MAX + 1] = [0; MESSAGE_BYTES_MAX + 1];
	&VAST
}

fn back(
	port: &mut impl FnMut(&[u8]) -> Result<Vec<u8>, PortError>,
	guest: impl FnOnce(ExternCHost) -> String,
) -> String {
	let mut calls = BackCalls::new(port);
	let told = calls.open(guest);
	let failed = calls.settle(Ok(ExternCAnswer::Message(Vec::new()))).expect_err("the refusal must be kept");
	assert_eq!(told, failed.to_string());
	told
}

#[test]
fn a_kept_host_answers_nothing_outside_the_call_it_came_with() {
	// A guest that still reaches the host here reads a transaction that is gone, or the one of another batch.
	let asked = |mut host: ExternCHost| host.call(&WATERMARK).map_err(|error| error.to_string());
	let closed = "no host call outside the guest call it was given to";
	let mut echo = HostPortEcho::default();
	let kept = |host: ExternCHost| {
		KEPT.set(Some(host));
		swallow(host, &[&WATERMARK])
	};
	call(kept, &mut echo).unwrap();
	let host = KEPT.get().unwrap();
	assert_eq!(asked(host), Err(closed.to_string()), "after the call");

	let stale = |_| {
		SEEN.with_borrow_mut(|seen| seen.push(KEPT.get().unwrap().call(&WATERMARK).unwrap_err().to_string()));
		handed(ExternCAnswer::Message(Vec::new()))
	};
	let refused = call(stale, &mut echo).expect_err("a stale host in a later call must fail that call");
	assert_eq!((SEEN.take(), refused.to_string()), (vec![closed.to_string()], closed.to_string()));

	let threaded = |mut host: ExternCHost| {
		let told = thread::scope(|scope| scope.spawn(move || host.call(&WATERMARK)).join().unwrap());
		SEEN.with_borrow_mut(|seen| seen.push(told.unwrap_err().to_string()));
		swallow(host, &[&WATERMARK])
	};
	call(threaded, &mut echo).unwrap();
	assert_eq!(SEEN.take(), [closed], "from another thread");
}

#[test]
fn a_panic_in_the_guest_unwinds_in_the_host_with_its_text() {
	// Reported as an error, the reason would say that the guest answered, and nobody would look for its panic.
	let mut guest = over_extern_c(Port {
		call: |_| panic!("apply fell over"),
		..Port::default()
	});
	let caught = catch_unwind(AssertUnwindSafe(|| apply(&mut guest, &mut HostPortEcho::default())));
	assert_eq!(panic_text(caught.unwrap_err()), "apply fell over");
	let caught = catch_unwind(AssertUnwindSafe(|| guest.create(OperatorId(1), &sample(0), &sample(0))));
	assert_eq!(panic_text(caught.unwrap_err()), "create fell over");
	guest.bind(&sample(0)).expect("the instance is still there after a panic");
}

#[test]
fn a_panic_in_the_guest_names_the_back_call_that_was_refused_before_it() {
	SCRIPT.set(|mut host| {
		host.call(&[200]).unwrap_err();
		handed(ExternCAnswer::Panic("fell over".to_string()))
	});
	let mut guest = made(&HOSTILE).unwrap();
	let caught = catch_unwind(AssertUnwindSafe(|| guest.call(&mut HostPortEcho::default(), &[1])));
	let text = panic_text(caught.unwrap_err());
	assert!(text.starts_with("fell over, after the host refused a call") && text.contains("200"), "{text}");
}

#[test]
fn a_panic_in_the_drop_of_a_guest_unwinds_in_the_host() {
	// A panic that leaves the C function aborts the process without a report.
	let guest = over_extern_c(Port {
		dropped: || panic!("drop fell over"),
		..Port::default()
	});
	let caught = catch_unwind(AssertUnwindSafe(|| drop(guest)));
	assert_eq!(panic_text(caught.unwrap_err()), "drop fell over");
}

#[test]
fn a_panic_in_the_host_waits_until_the_guest_returned() {
	// The guest swallows it and calls again: the host must not run on, and its own payload must come out.
	let mut guest = over_extern_c(Port {
		call: |host| {
			for _ in 0..2 {
				let told = host.flow_watermark().unwrap_err().to_string();
				SEEN.with_borrow_mut(|seen| seen.push(told));
			}
			Ok(())
		},
		..Port::default()
	});
	let mut falling = HostPortClient {
		transport: Falling(0),
	};
	let caught = catch_unwind(AssertUnwindSafe(|| apply(&mut guest, &mut falling)));
	assert_eq!(panic_text(caught.unwrap_err()), "host fell over in call 1");
	assert_eq!(falling.transport.0, 1);
	assert_eq!(
		SEEN.take(),
		[
			"the host panicked: host fell over in call 1",
			"the host panicked: the host panicked in an earlier call"
		]
	);
}

#[test]
fn an_instance_is_dropped_exactly_once() {
	let guest = made(&HOSTILE).unwrap();
	assert_eq!(DROPPED.get(), 0);
	drop(guest);
	assert_eq!(DROPPED.get(), 1);
}
