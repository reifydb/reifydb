// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod loader;

use arrow_array::RecordBatch;
use postcard::to_stdvec;
use reifydb_codec::row::view::Row;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_sdk::{common::extern_wasm::marshal::unmarshal_columns_from_bytes, error::SdkError};
use reifydb_value::{
	error::ValueError,
	value::{Value, column_view::ColumnView, value_type::ValueType},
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

		let batch = unmarshal_columns_from_bytes(&output_bytes)
			.map_err(|e| ext_err(ExtensionError::Invocation(e.to_string())))?;
		Ok(guest_output(&batch)?)
	}
}

fn guest_output(batch: &RecordBatch) -> Result<ProcedureOutput, ValueError> {
	let views = batch
		.schema_ref()
		.fields()
		.iter()
		.zip(batch.columns())
		.map(|(field, array)| ColumnView::try_from((array, field.as_ref())))
		.collect::<Result<Vec<_>, _>>()?;
	let columns = batch
		.schema_ref()
		.fields()
		.iter()
		.zip(&views)
		.map(|(field, view)| (field.name().to_string(), view.get_type()))
		.collect();
	let rows = (0..batch.num_rows())
		.map(|row| Row::new(Default::default(), views.iter().map(|view| view.get_value(row)).collect()))
		.collect();
	Ok(ProcedureOutput {
		columns,
		rows,
	})
}
