// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fs, path::Path, sync::Arc};

use reifydb_routine_abi::registry::RoutinesConfigurator;
use reifydb_sdk::{common::extern_wasm::types::WASM_FUNCTION_ABI_TAG, error::SdkError};
use reifydb_value::error::ValueError;

use super::ExternWasmScalarFunction;
use crate::loader::extern_wasm::ExternWasmModule;

pub fn register_extern_wasm_scalar_functions_from_dir(
	dir: &Path,
	mut builder: RoutinesConfigurator,
) -> Result<RoutinesConfigurator, ValueError> {
	let entries = fs::read_dir(dir).map_err(|e| {
		SdkError::Other(format!("Failed to read WASM scalar function directory {}: {}", dir.display(), e))
	})?;

	for entry in entries {
		let entry = entry.map_err(|e| SdkError::Other(format!("Failed to read directory entry: {}", e)))?;
		let path = entry.path();

		if path.extension().and_then(|s| s.to_str()) != Some("wasm") {
			continue;
		}

		let name = match path.file_stem().and_then(|s| s.to_str()) {
			Some(n) => n.to_string(),
			None => continue,
		};

		let wasm_bytes = fs::read(&path)
			.map_err(|e| SdkError::Other(format!("Failed to read WASM file {}: {}", path.display(), e)))?;

		let mut module = ExternWasmModule::load(&wasm_bytes, format!("WASM scalar function '{}'", name))?;
		module.check_abi_tag("function", WASM_FUNCTION_ABI_TAG)?;
		builder = builder.register_function(Arc::new(ExternWasmScalarFunction::new(name, module)));
	}

	Ok(builder)
}
