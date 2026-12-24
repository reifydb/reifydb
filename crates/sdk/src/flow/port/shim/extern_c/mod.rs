// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	ffi::c_void,
	mem::ManuallyDrop,
	panic::{AssertUnwindSafe, catch_unwind},
	slice,
};

use crate::{
	common::extern_c::wire::buffer::ExternCBuffer,
	error::SdkError,
	extern_c_operator_symbol,
	flow::{
		operator::{MountedOperator, OperatorMetadata, binding::OperatorGuest},
		port::{
			GuestPort, OPERATOR_PORT_ABI_TAG,
			hash::mix,
			message::HostTransport,
			shim::{MESSAGE_BYTES_MAX, RANGE_PAGE, answer},
		},
	},
};

const TABLE_VERSION: u64 = 1;
pub const EXTERN_C_OPERATOR_SYMBOL: &str = extern_c_operator_symbol!();
pub const EXTERN_C_OPERATOR_ABI_TAG: u64 = mix(OPERATOR_PORT_ABI_TAG, TABLE_VERSION);
const STATUS_MESSAGE: u32 = 0;
const STATUS_ERROR: u32 = 1;
const STATUS_PANIC: u32 = 2;

pub type ExternCFree = unsafe extern "C" fn(buffer: ExternCBuffer);

pub type ExternCHostCall =
	unsafe extern "C" fn(ticket: u64, message: *const u8, length: usize, reply: *mut ExternCBuffer) -> u32;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ExternCHost {
	ticket: u64,
	call: ExternCHostCall,
	free: ExternCFree,
}

impl ExternCHost {
	/// # Safety
	/// `call` must accept any ticket from any thread at any time, and any message that is readable for its length.
	/// It must write its reply and answer the status of [`ExternCAnswer::hand_over`]. `free` must free that reply.
	pub const unsafe fn new(ticket: u64, call: ExternCHostCall, free: ExternCFree) -> Self {
		Self {
			ticket,
			call,
			free,
		}
	}
}

impl HostTransport for ExternCHost {
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		let mut reply = ExternCBuffer::empty();
		// SAFETY: the message and the reply outlive the call, and `new` requires the rest of its caller.
		let status = unsafe { (self.call)(self.ticket, message.as_ptr(), message.len(), &mut reply) };
		// SAFETY: status and reply come from the call above and free belongs to the same host.
		match unsafe { ExternCAnswer::take(status, reply, self.free) }? {
			ExternCAnswer::Message(message) => Ok(message),
			ExternCAnswer::Error(text) => Err(SdkError::Other(text)),
			ExternCAnswer::Panic(text) => Err(SdkError::Other(format!("the host panicked: {text}"))),
		}
	}
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ExternCTable {
	pub abi_tag: u64,
	pub new: unsafe extern "C" fn(instance: *mut *mut c_void, reply: *mut ExternCBuffer) -> u32,
	pub call: unsafe extern "C" fn(
		instance: *mut c_void,
		host: ExternCHost,
		message: *const u8,
		length: usize,
		reply: *mut ExternCBuffer,
	) -> u32,
	pub free: ExternCFree,
	pub drop: unsafe extern "C" fn(instance: *mut c_void, reply: *mut ExternCBuffer) -> u32,
}

impl ExternCTable {
	pub const fn of<G>() -> Self
	where
		G: ExternCGuest,
	{
		Self {
			abi_tag: EXTERN_C_OPERATOR_ABI_TAG,
			new: new_guest::<G>,
			call: call_guest::<G>,
			free: free_buffer,
			drop: drop_guest::<G>,
		}
	}
}

pub trait ExternCGuest: 'static {
	type Port: GuestPort + Send;

	fn port() -> Self::Port;
}

impl<M> ExternCGuest for M
where
	M: MountedOperator + OperatorMetadata + 'static,
{
	type Port = OperatorGuest<M>;

	fn port() -> OperatorGuest<M> {
		OperatorGuest::new(RANGE_PAGE)
	}
}

/// # Safety
/// `instance` and `reply` must be valid for one write each.
unsafe extern "C" fn new_guest<G>(instance: *mut *mut c_void, reply: *mut ExternCBuffer) -> u32
where
	G: ExternCGuest,
{
	let answer = answer_caught(|| {
		let guest = Box::into_raw(Box::new(G::port()));
		// SAFETY: the host passes an instance pointer that is valid for one write.
		unsafe { instance.write(guest.cast()) };
		Ok(Vec::new())
	});
	// SAFETY: the host passes a reply pointer that is valid for one write.
	unsafe { answer.hand_over(reply) }
}

/// # Safety
/// `instance` must come from [`new_guest`] of the same guest and must not be dropped or in use. `message` must be
/// readable for `length` bytes and `reply` valid for one write.
unsafe extern "C" fn call_guest<G>(
	instance: *mut c_void,
	host: ExternCHost,
	message: *const u8,
	length: usize,
	reply: *mut ExternCBuffer,
) -> u32
where
	G: ExternCGuest,
{
	let answer = answer_caught(|| {
		// SAFETY: the host lends the message for this call, unchanged.
		let message = unsafe { read_lent(message, length) }?;
		// SAFETY: instance is a live G::Port of new_guest::<G>, and the host makes one call at a time.
		let guest = unsafe { &mut *instance.cast::<G::Port>() };
		Ok(answer(guest, host, message)?)
	});
	// SAFETY: the host passes a reply pointer that is valid for one write.
	unsafe { answer.hand_over(reply) }
}

/// # Safety
/// `instance` must come from [`new_guest`] of the same guest and is gone after this call. `reply` must be valid for
/// one write.
unsafe extern "C" fn drop_guest<G>(instance: *mut c_void, reply: *mut ExternCBuffer) -> u32
where
	G: ExternCGuest,
{
	let answer = answer_caught(|| {
		// SAFETY: instance comes from new_guest::<G> and the host drops it once and never uses it again.
		drop(unsafe { Box::from_raw(instance.cast::<G::Port>()) });
		Ok(Vec::new())
	});
	// SAFETY: the host passes a reply pointer that is valid for one write.
	unsafe { answer.hand_over(reply) }
}

fn answer_caught<A>(answer: A) -> ExternCAnswer
where
	A: FnOnce() -> Result<Vec<u8>, SdkError>,
{
	match catch_unwind(AssertUnwindSafe(answer)) {
		Ok(Ok(message)) => ExternCAnswer::Message(message),
		Ok(Err(error)) => ExternCAnswer::Error(error.to_string()),
		Err(payload) => ExternCAnswer::Panic(describe_panic(payload.as_ref())),
	}
}

pub fn describe_panic(payload: &(dyn Any + Send)) -> String {
	let text = payload.downcast_ref::<&'static str>().map(|text| text.to_string());
	text.or_else(|| payload.downcast_ref::<String>().cloned())
		.unwrap_or_else(|| "<non-string panic payload>".to_string())
}

#[derive(Debug, PartialEq, Eq)]
pub enum ExternCAnswer {
	Message(Vec<u8>),
	Error(String),
	Panic(String),
}

impl ExternCAnswer {
	/// # Safety
	/// `reply` must be valid for one write. The reader must give the buffer back to [`free_buffer`] of this binary.
	pub unsafe fn hand_over(self, reply: *mut ExternCBuffer) -> u32 {
		let (status, bytes) = match self {
			ExternCAnswer::Message(message) => (STATUS_MESSAGE, message),
			ExternCAnswer::Error(text) => (STATUS_ERROR, text.into_bytes()),
			ExternCAnswer::Panic(text) => (STATUS_PANIC, text.into_bytes()),
		};
		let mut bytes = ManuallyDrop::new(bytes);
		let buffer = ExternCBuffer {
			ptr: bytes.as_mut_ptr(),
			len: bytes.len(),
			cap: bytes.capacity(),
		};
		// SAFETY: the caller guarantees that reply is valid for one write.
		unsafe { reply.write(buffer) };
		status
	}

	/// # Safety
	/// `status` and `buffer` must come from one call of the other side, `free` must be the function of that side
	/// that frees its buffers, and a buffer that is not null must be readable for its announced length.
	pub unsafe fn take(status: u32, buffer: ExternCBuffer, free: ExternCFree) -> Result<Self, SdkError> {
		// SAFETY: the buffer stays allocated and unchanged until it is freed below.
		let bytes = unsafe { read_buffer(&buffer) }.map(<[u8]>::to_vec);
		if !buffer.ptr.is_null() {
			// SAFETY: the buffer belongs to the side of free, was not freed yet and is not used below.
			unsafe { free(buffer) };
		}
		let bytes = bytes?;
		match status {
			STATUS_MESSAGE => Ok(ExternCAnswer::Message(bytes)),
			STATUS_ERROR => Ok(ExternCAnswer::Error(String::from_utf8_lossy(&bytes).into_owned())),
			STATUS_PANIC => Ok(ExternCAnswer::Panic(String::from_utf8_lossy(&bytes).into_owned())),
			status => Err(SdkError::Other(format!(
				"an extern-C operator call ended with the unknown status {status}"
			))),
		}
	}
}

/// # Safety
/// The buffer must be null or readable for its announced length, unchanged, while it is borrowed.
unsafe fn read_buffer(buffer: &ExternCBuffer) -> Result<&[u8], SdkError> {
	if buffer.len > buffer.cap {
		return Err(SdkError::Other(format!(
			"an extern-C operator buffer announces {} bytes and holds {}",
			buffer.len, buffer.cap
		)));
	}
	// SAFETY: the caller guarantees that a buffer that is not null is readable for its length.
	unsafe { read_lent(buffer.ptr, buffer.len) }
}

/// # Safety
/// `bytes` must be null or readable for `length` bytes, unchanged, for the returned lifetime.
pub unsafe fn read_lent<'lent>(bytes: *const u8, length: usize) -> Result<&'lent [u8], SdkError> {
	if bytes.is_null() {
		return Err(SdkError::Other(format!("an extern-C operator message of {length} bytes has no address")));
	}
	check_length(length)?;
	// SAFETY: bytes is not null, the length is far below isize::MAX and the caller guarantees the rest.
	Ok(unsafe { slice::from_raw_parts(bytes, length) })
}

pub fn check_length(length: usize) -> Result<(), SdkError> {
	if length > MESSAGE_BYTES_MAX {
		return Err(SdkError::Other(format!(
			"an extern-C operator message of {length} bytes is above the limit of {MESSAGE_BYTES_MAX}"
		)));
	}
	Ok(())
}

/// # Safety
/// `buffer` must come from [`ExternCAnswer::hand_over`] of this binary, unchanged, and must be freed only once.
pub unsafe extern "C" fn free_buffer(buffer: ExternCBuffer) {
	// SAFETY: hand_over took these parts from a Vec<u8> of this binary and nothing else owns them.
	drop(unsafe { Vec::from_raw_parts(buffer.ptr.cast_mut(), buffer.len, buffer.cap) });
}

#[cfg(test)]
mod tests;
