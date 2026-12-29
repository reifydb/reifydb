// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use core::ffi::c_void;

use reifydb_codec::{
	result_set::{ResultSet, decode::decode_result_sets},
	value::encode_params,
};
use reifydb_value::params::Params;

use crate::{
	common::extern_c::wire::{buffer::ExternCBuffer, status::EXTERN_C_OK},
	error::SdkError,
	procedure::extern_c::wire::context::ExternCContextRaw,
};

pub struct ExternCProcedureContext {
	pub(crate) ctx: *mut ExternCContextRaw,
}

impl ExternCProcedureContext {
	/// # Safety
	/// `ctx` must point to a valid `ExternCContextRaw` for as long as the returned context is used.
	pub unsafe fn new(ctx: *mut ExternCContextRaw) -> Self {
		assert!(!ctx.is_null(), "ExternCContextRaw pointer must not be null");
		Self {
			ctx,
		}
	}

	pub fn query(&self, query: &str, params: Params) -> Result<Vec<ResultSet>, SdkError> {
		raw_procedure_query(self, query, params)
	}
}

pub(crate) fn raw_procedure_query(
	ctx: &ExternCProcedureContext,
	query: &str,
	params: Params,
) -> Result<Vec<ResultSet>, SdkError> {
	let params_bytes = encode_params(&params)
		.map_err(|e| SdkError::Serialization(format!("failed to serialize params: {}", e)))?;

	let mut output = ExternCBuffer::empty();

	// SAFETY: ExternCProcedureContext::new requires ctx.ctx to point to a valid ExternCContextRaw for as long as
	// the context is used; query and params_bytes outlive the callback. The host leaves output
	// either empty or pointing at a live host allocation of output.len bytes, which is read only before the free
	// and freed once, with the size it was allocated with.
	let (result, decoded) = unsafe {
		let callbacks = &(*ctx.ctx).callbacks;
		let result = (callbacks.rql.rql)(
			ctx.ctx as *mut c_void,
			query.as_ptr(),
			query.len(),
			params_bytes.as_ptr(),
			params_bytes.len(),
			&mut output,
		);
		let decoded = (result == EXTERN_C_OK).then(|| decode_result_sets(output.as_slice()));
		(callbacks.memory.free)(output.ptr.cast_mut(), output.len);
		(result, decoded)
	};

	match decoded {
		Some(result_sets) => {
			result_sets.map_err(|e| SdkError::Serialization(format!("failed to deserialize result: {}", e)))
		}
		None => Err(SdkError::Other(format!("host_rql failed with code {}", result))),
	}
}
