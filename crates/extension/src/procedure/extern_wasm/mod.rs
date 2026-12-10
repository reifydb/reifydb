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
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::{error::ExtensionError, function::extern_wasm::wrong_uuid_version, loader::extern_wasm::ExternWasmModule};

fn ext_err(err: ExtensionError) -> RoutineError {
	RoutineError::Wrapped(Box::new(ValueError::from(SdkError::Other(err.to_string()))))
}

pub struct ExternWasmProcedure {
	info: RoutineInfo,
	module: ExternWasmModule,
}

impl ExternWasmProcedure {
	pub fn new(name: impl Into<String>, module: ExternWasmModule) -> Self {
		let name = name.into();
		Self {
			info: RoutineInfo::new(&name),
			module,
		}
	}

	pub fn name(&self) -> &str {
		&self.info.name
	}
}

// SAFETY: holds a name and a compiled module; each call instantiates its own store from it, sharing nothing mutable.
unsafe impl Send for ExternWasmProcedure {}
unsafe impl Sync for ExternWasmProcedure {}

impl Procedure for ExternWasmProcedure {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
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

		let output_bytes = self
			.module
			.instance()
			.and_then(|mut instance| instance.call("procedure", &params_bytes))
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
	for (row_index, row) in rows.iter().enumerate() {
		if let Some((what, version, expected)) = row.overlay().iter().find_map(wrong_uuid_version) {
			return Err(ext_err(ExtensionError::Invocation(format!(
				"guest {what} at row {row_index} is a uuid v{version}, not a uuid v{expected}"
			))));
		}
	}
	let columns = shape
		.fields()
		.iter()
		.map(|field| {
			(
				field.name.clone(),
				TypeSpec {
					value_type: field.constraint.get_type(),
					optional: field.constraint.is_optional(),
				},
			)
		})
		.collect();
	Ok(ProcedureOutput {
		columns,
		rows,
	})
}

#[cfg(test)]
mod tests;
