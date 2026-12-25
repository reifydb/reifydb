// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod imports;
mod message;

use std::mem::transmute;

use wasmtime::{
	Config, Engine, Error, InstancePre, Module, Store, StoreLimits, StoreLimitsBuilder, Trap as WasmTrap,
	TypedFunc, WasmBacktrace, WasmFeatures,
};

use crate::{
	LoadError,
	guest::{
		imports::GuestPanic,
		message::{Mailbox, Piece},
	},
	instructions::Instructions,
	memory_bytes::MemoryBytes,
	module::Trap,
	stack_size::StackSize,
};

const TABLE_ELEMENTS_MAX: usize = 65_536;

pub type HostCall<'host> = dyn FnMut(&[u8]) -> Result<Vec<u8>, Trap> + 'host;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GuestLimits {
	pub instructions: Instructions,
	pub memory: MemoryBytes,
	pub message: MemoryBytes,
	pub stack: StackSize,
}

pub struct GuestModule {
	instance: InstancePre<HostState>,
	limits: GuestLimits,
}

impl GuestModule {
	pub fn load(binary: &[u8], limits: GuestLimits) -> Result<Self, LoadError> {
		let engine = Engine::new(&config(limits)).map_err(uncompiled)?;
		let module = Module::from_binary(&engine, binary).map_err(uncompiled)?;
		let instance = imports::linker(&engine)
			.and_then(|linker| linker.instantiate_pre(&module))
			.map_err(unlinked)?;
		Ok(Self {
			instance,
			limits,
		})
	}

	pub fn instance(&self, abi_tag: u64) -> Result<GuestInstance, LoadError> {
		let limits = StoreLimitsBuilder::new()
			.memory_size(self.limits.memory.bytes())
			.table_elements(TABLE_ELEMENTS_MAX)
			.instances(1)
			.memories(1)
			.tables(1)
			.trap_on_grow_failure(true)
			.build();
		let state = HostState {
			limits,
			reach: None,
		};
		let mut store = Store::new(self.instance.module().engine(), state);
		store.limiter(|state| &mut state.limits);
		let refused = |error| unlinked(Error::msg(explain(&error, self.limits)));
		store.set_fuel(self.limits.instructions.instructions()).map_err(refused)?;
		let instance = self.instance.instantiate(&mut store).map_err(refused)?;
		let reported = instance
			.get_typed_func::<(), u64>(&mut store, "abi_tag")
			.and_then(|abi_tag| abi_tag.call(&mut store, ()))
			.map_err(refused)?;
		if reported != abi_tag {
			return Err(LoadError::AbiMismatch {
				guest: reported,
				host: abi_tag,
			});
		}
		let mailbox = Mailbox {
			memory: instance
				.get_memory(&mut store, "memory")
				.ok_or_else(|| LoadError::Unlinkable("the guest exports no memory".to_string()))?,
			alloc: instance.get_typed_func(&mut store, "alloc").map_err(unlinked)?,
			message: self.limits.message,
		};
		Ok(GuestInstance {
			dealloc: instance.get_typed_func(&mut store, "dealloc").map_err(unlinked)?,
			call: instance.get_typed_func(&mut store, "call").map_err(unlinked)?,
			mailbox,
			store,
			limits: self.limits,
		})
	}
}

pub struct GuestInstance {
	store: Store<HostState>,
	mailbox: Mailbox,
	call: TypedFunc<(u32, u32), u64>,
	dealloc: TypedFunc<(u32, u32), ()>,
	limits: GuestLimits,
}

impl GuestInstance {
	pub fn call(&mut self, host: &mut HostCall<'_>, message: &[u8]) -> Result<Vec<u8>, Trap> {
		self.exchange(host, message).map_err(|error| {
			let said = explain(&error, self.limits);
			match error.is::<GuestPanic>() {
				true => Trap::Panic(said),
				false => Trap::Error(said),
			}
		})
	}

	fn exchange(&mut self, host: &mut HostCall<'_>, message: &[u8]) -> Result<Vec<u8>, Error> {
		self.store.set_fuel(self.limits.instructions.instructions())?;
		let message = self.mailbox.deliver(&mut self.store, message)?;
		let visit = Visit::open(&mut self.store, &self.mailbox, host);
		let reply = Piece::unpack(self.call.call(&mut *visit.store, message.parts())?);
		drop(visit);
		let answer = self.mailbox.read(&self.store, reply)?.to_vec();
		self.dealloc.call(&mut self.store, reply.parts())?;
		Ok(answer)
	}
}

struct HostState {
	limits: StoreLimits,
	reach: Option<Reach>,
}

struct Reach {
	host: HostPointer,
	mailbox: Mailbox,
}

struct HostPointer(*mut HostCall<'static>);

// SAFETY: a pointer exists only while `GuestInstance::call` holds the instance exclusively, so none is ever moved to
// another thread.
unsafe impl Send for HostPointer {}

struct Visit<'call> {
	store: &'call mut Store<HostState>,
}

impl<'call> Visit<'call> {
	fn open(store: &'call mut Store<HostState>, mailbox: &Mailbox, host: &'call mut HostCall<'_>) -> Self {
		// SAFETY: only the lifetime changes; the visit borrows the host for `'call` and takes the pointer back
		// when it is dropped, so the pointer is never read after that borrow ends.
		let host = unsafe { transmute::<*mut HostCall<'_>, *mut HostCall<'static>>(host) };
		store.data_mut().reach = Some(Reach {
			host: HostPointer(host),
			mailbox: mailbox.clone(),
		});
		Self {
			store,
		}
	}
}

impl Drop for Visit<'_> {
	fn drop(&mut self) {
		self.store.data_mut().reach = None;
	}
}

fn config(limits: GuestLimits) -> Config {
	let mut config = Config::new();
	config.consume_fuel(true);
	config.max_wasm_stack(limits.stack.bytes());
	let refused = WasmFeatures::THREADS
		| WasmFeatures::RELAXED_SIMD
		| WasmFeatures::MEMORY64
		| WasmFeatures::GC
		| WasmFeatures::FUNCTION_REFERENCES
		| WasmFeatures::EXCEPTIONS
		| WasmFeatures::GC_TYPES;
	config.wasm_features(refused, false);
	config
}

fn uncompiled(error: Error) -> LoadError {
	LoadError::CompilationFailed(format!("{error:#}"))
}

fn unlinked(error: Error) -> LoadError {
	LoadError::Unlinkable(format!("{error:#}"))
}

fn explain(error: &Error, limits: GuestLimits) -> String {
	let cause = match error.downcast_ref::<WasmTrap>() {
		Some(WasmTrap::OutOfFuel) => {
			format!("the guest used up its {} instructions", limits.instructions.instructions())
		}
		_ => error.root_cause().to_string(),
	};
	match error.downcast_ref::<WasmBacktrace>() {
		Some(backtrace) => format!("{cause}\n{backtrace}"),
		None => cause,
	}
}
