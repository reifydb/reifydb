// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	cell::Cell,
	panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
	ptr::NonNull,
	sync::atomic::{AtomicU64, Ordering},
};

use reifydb_sdk::{
	common::extern_c::wire::buffer::ExternCBuffer,
	error::SdkError,
	flow::port::{
		message::PortError,
		shim::extern_c::{ExternCAnswer, ExternCHost, check_length, describe_panic, free_buffer, read_lent},
	},
};

static TICKET_NEXT: AtomicU64 = AtomicU64::new(1);

thread_local! {
	static OPEN: Cell<Option<NonNull<BackCalls<'static>>>> = const { Cell::new(None) };
}

type Port<'call> = dyn FnMut(&[u8]) -> Result<Vec<u8>, PortError> + 'call;

pub(crate) struct BackCalls<'call> {
	port: &'call mut Port<'call>,
	ticket: u64,
	refused: Option<SdkError>,
	panic: Option<Box<dyn Any + Send>>,
}

struct Restored(Option<NonNull<BackCalls<'static>>>);

impl Drop for Restored {
	fn drop(&mut self) {
		OPEN.set(self.0);
	}
}

impl<'call> BackCalls<'call> {
	pub(crate) fn new(port: &'call mut Port<'call>) -> Self {
		Self {
			port,
			ticket: TICKET_NEXT.fetch_add(1, Ordering::Relaxed),
			refused: None,
			panic: None,
		}
	}

	pub(crate) fn open<R>(&mut self, call: impl FnOnce(ExternCHost) -> R) -> R {
		// SAFETY: answer_back takes any ticket on any thread, and free_buffer frees what it hands over.
		let host = unsafe { ExternCHost::new(self.ticket, answer_back, free_buffer) };
		let _restored = Restored(OPEN.replace(Some(NonNull::from(self).cast())));
		call(host)
	}

	pub(crate) fn settle(self, answer: Result<ExternCAnswer, SdkError>) -> Result<ExternCAnswer, SdkError> {
		if let Some(payload) = self.panic {
			resume_unwind(payload);
		}
		match (answer, self.refused) {
			(answer, None) => answer,
			(Ok(ExternCAnswer::Panic(text)), Some(refused)) => {
				Ok(ExternCAnswer::Panic(format!("{text}, after the host refused a call: {refused}")))
			}
			(_, Some(refused)) => Err(refused),
		}
	}

	fn answer(&mut self, ticket: u64, message: Result<&[u8], SdkError>) -> ExternCAnswer {
		if self.panic.is_some() {
			return ExternCAnswer::Panic("the host panicked in an earlier call".to_string());
		}
		match catch_unwind(AssertUnwindSafe(|| self.dispatch(ticket, message))) {
			Ok(Ok(reply)) => ExternCAnswer::Message(reply),
			Ok(Err(refused)) => {
				let text = refused.to_string();
				self.refused.get_or_insert(refused);
				ExternCAnswer::Error(text)
			}
			Err(payload) => {
				let text = describe_panic(payload.as_ref());
				self.panic = Some(payload);
				ExternCAnswer::Panic(text)
			}
		}
	}

	fn dispatch(&mut self, ticket: u64, message: Result<&[u8], SdkError>) -> Result<Vec<u8>, SdkError> {
		if ticket != self.ticket {
			return Err(closed());
		}
		let reply = (self.port)(message?)?;
		check_length(reply.len())?;
		Ok(reply)
	}
}

fn closed() -> SdkError {
	SdkError::Other("no host call outside the guest call it was given to".to_string())
}

/// # Safety
/// `message` must have no address or be readable for `length` bytes, and `reply` must be valid for one write.
unsafe extern "C" fn answer_back(ticket: u64, message: *const u8, length: usize, reply: *mut ExternCBuffer) -> u32 {
	let answer = match OPEN.take() {
		Some(mut open) => {
			let _restored = Restored(Some(open));
			// SAFETY: the guest lends the message for this call, unchanged.
			let message = unsafe { read_lent(message, length) };
			// SAFETY: open removes the pointer before its borrow ends, and take leaves no second user.
			unsafe { open.as_mut() }.answer(ticket, message)
		}
		None => ExternCAnswer::Error(closed().to_string()),
	};
	// SAFETY: the guest passes a reply pointer that is valid for one write.
	unsafe { answer.hand_over(reply) }
}
