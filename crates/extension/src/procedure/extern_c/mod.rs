// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod loader;

use std::{cell::UnsafeCell, ffi::c_void, ptr};

use reifydb_codec::{row::wire::decode_rows, value::encode_params};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_sdk::{
	common::extern_c::wire::callbacks::{memory::MemoryCallbacks, rql::RqlCallbacks},
	error::SdkError,
	flow::operator::extern_c::binding::arena::Arena,
	procedure::extern_c::wire::{
		callbacks::{ProcedureCallbacks, RowCallbacks},
		context::ExternCContextRaw,
		descriptor::ExternCProcedureDescriptor,
		vtable::ExternCProcedureVTable,
	},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	reifydb_assertions,
	value::{Value, value_type::ValueType},
};
use tracing::instrument;

use super::callbacks::extern_c::{
	memory,
	rows::{RowSink, host_rows_emit, with_row_sink},
	rql,
};
use crate::callbacks::extern_c::panic::call_with_abort_on_panic;

thread_local! {
	static EXTERN_C_PROC_ARENA: UnsafeCell<Arena> = UnsafeCell::new(Arena::new());
}

pub struct ExternCProcedure {
	info: RoutineInfo,
	#[allow(dead_code)]
	descriptor: ExternCProcedureDescriptor,
	vtable: ExternCProcedureVTable,

	instance: Mutex<*mut c_void>,

	cached_ctx: UnsafeCell<ExternCContextRaw>,
}

impl ExternCProcedure {
	pub fn new(name: impl Into<String>, descriptor: ExternCProcedureDescriptor, instance: *mut c_void) -> Self {
		let vtable = descriptor.vtable;
		let name = name.into();

		Self {
			info: RoutineInfo::new(&name),
			descriptor,
			vtable,
			instance: Mutex::new(instance),
			cached_ctx: UnsafeCell::new(ExternCContextRaw {
				txn_ptr: ptr::null_mut(),
				executor_ptr: ptr::null(),
				batch_time_nanos: 0,
				callbacks: procedure_host_callbacks(),
			}),
		}
	}
}

// SAFETY: instance and cached_ctx are only touched while the instance Mutex is held.
unsafe impl Send for ExternCProcedure {}
unsafe impl Sync for ExternCProcedure {}

impl Drop for ExternCProcedure {
	fn drop(&mut self) {
		let instance = *self.instance.lock();
		if !instance.is_null() {
			// SAFETY: instance came from this descriptor's create; Drop runs at most once.
			unsafe { (self.vtable.destroy)(instance) };
		}
	}
}

fn procedure_host_callbacks() -> ProcedureCallbacks {
	ProcedureCallbacks {
		memory: MemoryCallbacks {
			alloc: memory::host_alloc,
			free: memory::host_free,
		},
		rql: RqlCallbacks {
			rql: rql::host_rql,
		},
		rows: RowCallbacks {
			emit: host_rows_emit,
		},
	}
}

impl Procedure for ExternCProcedure {
	fn output(&self) -> Option<Vec<(String, ValueType)>> {
		None
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for ExternCProcedure {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	#[instrument(name = "procedure::extern_c::execute", level = "trace", skip_all)]
	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let instance_guard = self.instance.lock();
		let instance = *instance_guard;

		let params_bytes = self.serialize_params(ctx)?;
		self.reset_arena();
		self.prepare_extern_c_context(ctx);
		let (result_code, sink) = with_row_sink(|| self.invoke_instance(instance, &params_bytes));
		drop(instance_guard);
		collect_output(&ctx.fragment, result_code, sink)
	}
}

impl ExternCProcedure {
	#[inline]
	fn serialize_params(&self, ctx: &ProcedureContext<'_, '_>) -> Result<Vec<u8>, RoutineError> {
		encode_params(ctx.params).map_err(|e| {
			RoutineError::Wrapped(Box::new(
				SdkError::Other(format!("Failed to serialize params: {}", e)).into(),
			))
		})
	}

	#[inline]
	fn reset_arena(&self) {
		// SAFETY: the arena is thread-local and nothing marshalled into it outlives a call.
		EXTERN_C_PROC_ARENA.with(|cell| unsafe { (*cell.get()).clear() });
	}

	#[inline]
	fn prepare_extern_c_context(&self, ctx: &mut ProcedureContext<'_, '_>) {
		let extern_c_ctx_ptr = self.cached_ctx.get();
		// SAFETY: cached_ctx owns the ExternCContextRaw for the life of self; execute holds the Mutex.
		unsafe {
			(*extern_c_ctx_ptr).txn_ptr = ctx.tx as *mut Transaction<'_> as *mut c_void;
			(*extern_c_ctx_ptr).batch_time_nanos = ctx.runtime_context.clock.now().to_nanos();
		}
	}

	#[inline]
	fn invoke_instance(&self, instance: *mut c_void, params_bytes: &[u8]) -> i32 {
		reifydb_assertions! {
			assert!(
				!instance.is_null(),
				"extern-C procedure instance pointer is null at call time; invoking vtable.call with a \
				 null instance is undefined behaviour inside the dlopen'd operator and would \
				 crash the host"
			);
		}

		let extern_c_ctx_ptr = self.cached_ctx.get();
		// SAFETY: instance is non-null under the held Mutex; params_bytes outlives the call.
		call_with_abort_on_panic("procedure::call", || unsafe {
			(self.vtable.call)(instance, extern_c_ctx_ptr, params_bytes.as_ptr(), params_bytes.len())
		})
	}
}

fn collect_output(procedure: &Fragment, result_code: i32, sink: RowSink) -> Result<ProcedureOutput, RoutineError> {
	match (sink, result_code) {
		(RowSink::Twice, _) => Err(RoutineError::ProcedureExecutionFailed {
			procedure: procedure.clone(),
			reason: "the guest emitted rows more than once in one call".to_string(),
		}),
		(_, code) if code != 0 => Err(RoutineError::Wrapped(Box::new(
			SdkError::Other(format!("extern-C procedure call failed with code: {}", code)).into(),
		))),
		(RowSink::Rows(bytes), _) => guest_rows(&bytes),
		(RowSink::Empty, _) => Ok(ProcedureOutput::empty()),
	}
}

fn guest_rows(bytes: &[u8]) -> Result<ProcedureOutput, RoutineError> {
	let (shape, rows) = decode_rows(bytes).map_err(|e| {
		RoutineError::Wrapped(Box::new(
			SdkError::Serialization(format!("Failed to deserialize procedure rows: {}", e)).into(),
		))
	})?;
	let columns = shape.fields().iter().map(|field| (field.name.clone(), field.constraint.get_type())).collect();
	Ok(ProcedureOutput {
		columns,
		rows,
	})
}

#[cfg(test)]
mod tests;
