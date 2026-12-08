// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod loader;

use postcard::to_stdvec;
use reifydb_codec::row::wire::decode_rows;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_sdk::error::SdkError;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, value_type::ValueType},
};

use crate::{error::ExtensionError, loader::extern_wasm::invoke_extern_wasm_module};

fn ext_err(err: ExtensionError) -> RoutineError {
	RoutineError::Wrapped(Box::new(ValueError::from(SdkError::Other(err.to_string()))))
}

pub struct ExternWasmProcedure {
	info: RoutineInfo,
	wasm_bytes: Vec<u8>,
}

impl ExternWasmProcedure {
	pub fn new(name: impl Into<String>, wasm_bytes: Vec<u8>) -> Self {
		let name = name.into();
		Self {
			info: RoutineInfo::new(&name),
			wasm_bytes,
		}
	}

	pub fn name(&self) -> &str {
		&self.info.name
	}
}

// SAFETY: holds only a name and module bytes; each call instantiates the module fresh, sharing nothing.
unsafe impl Send for ExternWasmProcedure {}
unsafe impl Sync for ExternWasmProcedure {}

impl Procedure for ExternWasmProcedure {
	fn output(&self) -> Option<Vec<(String, ValueType)>> {
		None
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for ExternWasmProcedure {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let params_bytes = to_stdvec(ctx.params).map_err(|e| {
			ext_err(ExtensionError::Invocation(format!(
				"WASM procedure '{}' failed to serialize params: {}",
				self.info.name, e
			)))
		})?;

		let label = format!("WASM procedure '{}'", self.info.name);
		let output_bytes = invoke_extern_wasm_module(&self.wasm_bytes, "procedure", &params_bytes, &label)
			.map_err(ext_err)?;

		checked_output(&ctx.fragment, decoded_output(&output_bytes)?)
	}
}

fn checked_output(procedure: &Fragment, output: ProcedureOutput) -> Result<ProcedureOutput, RoutineError> {
	if output.columns.is_empty() && !output.rows.is_empty() {
		return Err(RoutineError::ProcedureExecutionFailed {
			procedure: procedure.clone(),
			reason: format!("guest sent {} rows but no columns", output.rows.len()),
		});
	}
	Ok(output)
}

fn decoded_output(bytes: &[u8]) -> Result<ProcedureOutput, RoutineError> {
	let (shape, rows) = decode_rows(bytes).map_err(|e| ext_err(ExtensionError::Invocation(e.to_string())))?;
	let columns = shape.fields().iter().map(|field| (field.name.clone(), field.constraint.get_type())).collect();
	Ok(ProcedureOutput {
		columns,
		rows,
	})
}

#[cfg(test)]
mod tests;
