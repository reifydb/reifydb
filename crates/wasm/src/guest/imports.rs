// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error,
	fmt::{self, Display, Formatter},
};

use wasmtime::{Caller, Engine, Error, Extern, Linker};

use crate::guest::{HostState, message::Piece};

const MODULE: &str = "reifydb";
const PANIC_BYTES_MAX: usize = 65_536;

#[derive(Debug)]
pub(crate) struct GuestPanic(String);

impl Display for GuestPanic {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.write_str(&self.0)
	}
}

impl error::Error for GuestPanic {}

pub(crate) fn linker(engine: &Engine) -> Result<Linker<HostState>, Error> {
	let mut linker = Linker::new(engine);
	linker.func_wrap(MODULE, "host_call", host_call)?;
	linker.func_wrap(MODULE, "panic", panic)?;
	Ok(linker)
}

fn host_call(mut caller: Caller<'_, HostState>, at: u32, len: u32) -> Result<u64, Error> {
	let Some(reach) = caller.data_mut().reach.take() else {
		return Err(Error::msg("the guest called the host while no call of the host was running"));
	};
	let message = reach.mailbox.read(&caller, Piece::new(at, len))?;
	// SAFETY: the visit that stored the pointer still borrows the host, and the pointer was taken out of the state,
	// so a guest that calls back from inside `alloc` finds none and no second reference exists.
	let host = unsafe { &mut *reach.host.0 };
	let answer = host(message).map_err(|refused| Error::msg(refused.to_string()))?;
	let piece = reach.mailbox.deliver(&mut caller, &answer)?;
	caller.data_mut().reach = Some(reach);
	Ok(piece.pack())
}

fn panic(mut caller: Caller<'_, HostState>, at: u32, len: u32) -> Result<(), Error> {
	let memory = caller.get_export("memory").and_then(Extern::into_memory);
	let said = memory.and_then(|memory| {
		let start = usize::try_from(at).ok()?;
		let len = usize::try_from(len).ok()?.min(PANIC_BYTES_MAX);
		memory.data(&caller).get(start..start.checked_add(len)?)
	});
	Err(Error::new(GuestPanic(match said {
		Some(said) => format!("the guest panicked: {}", String::from_utf8_lossy(said)),
		None => format!("the guest panicked, its message of {len} bytes at {at} lies outside its memory"),
	})))
}
