// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_wasm::{Engine, SpawnBinary, module::value::Value, source};

use crate::error::ExtensionError;

pub struct ExternWasmModule {
	engine: Engine,
	label: String,
}

impl ExternWasmModule {
	pub fn load(wasm_bytes: &[u8], label: impl Into<String>) -> Result<Self, ExtensionError> {
		let label = label.into();
		let mut engine = Engine::default();
		engine.spawn(source::binary::bytes(wasm_bytes))
			.map_err(|e| ExtensionError::ExternWasmLoad(format!("{} failed to load: {:?}", label, e)))?;
		Ok(Self {
			engine,
			label,
		})
	}

	pub fn check_abi_tag(&mut self, kind: &str, expected: u32) -> Result<(), ExtensionError> {
		let reported = match self.engine.invoke("abi_tag", &[]) {
			Ok(result) => match result.first() {
				Some(Value::I32(tag)) if *tag as u32 == expected => return Ok(()),
				Some(Value::I32(tag)) => format!("{:#06x}", *tag as u32),
				other => format!("no tag ({:?})", other),
			},
			Err(e) => format!("no tag ({})", e),
		};
		Err(ExtensionError::ExternWasmLoad(format!(
			"{}: extern-WASM {} ABI tag mismatch: module reports {}, host expects {:#06x}",
			self.label, kind, reported, expected
		)))
	}

	pub fn instance(&self) -> Result<ExternWasmInstance, ExtensionError> {
		let engine = self.engine.instantiate().map_err(|e| {
			ExtensionError::ExternWasmLoad(format!("{} failed to instantiate: {:?}", self.label, e))
		})?;
		Ok(ExternWasmInstance {
			engine,
			label: self.label.clone(),
		})
	}
}

pub struct ExternWasmInstance {
	engine: Engine,
	label: String,
}

impl ExternWasmInstance {
	pub fn call(&mut self, function_name: &str, input_bytes: &[u8]) -> Result<Vec<u8>, ExtensionError> {
		let label = &self.label;
		self.engine
			.refuel()
			.map_err(|e| ExtensionError::Invocation(format!("{} refuel failed: {:?}", label, e)))?;

		let alloc_result = self
			.engine
			.invoke("alloc", &[Value::I32(input_bytes.len() as i32)])
			.map_err(|e| ExtensionError::Invocation(format!("{} alloc failed: {:?}", label, e)))?;

		let input_ptr = match alloc_result.first() {
			Some(Value::I32(v)) => *v,
			_ => {
				return Err(ExtensionError::Invocation(format!(
					"{}: alloc returned unexpected result",
					label
				)));
			}
		};

		self.engine
			.write_memory(input_ptr as usize, input_bytes)
			.map_err(|e| ExtensionError::Invocation(format!("{} write_memory failed: {:?}", label, e)))?;

		let result = self
			.engine
			.invoke(function_name, &[Value::I32(input_ptr), Value::I32(input_bytes.len() as i32)])
			.map_err(|e| {
				ExtensionError::Invocation(format!("{} {} call failed: {:?}", label, function_name, e))
			})?;

		let output_ptr = match result.first() {
			Some(Value::I32(v)) => *v as usize,
			_ => {
				return Err(ExtensionError::Invocation(format!(
					"{}: {} returned unexpected result",
					label, function_name
				)));
			}
		};

		let len_bytes = self.engine.read_memory(output_ptr, 4).map_err(|e| {
			ExtensionError::Invocation(format!("{} read output length failed: {:?}", label, e))
		})?;

		let output_len = u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as usize;

		let output = self.engine.read_memory(output_ptr + 4, output_len).map_err(|e| {
			ExtensionError::Invocation(format!("{} read output data failed: {:?}", label, e))
		})?;

		self.engine
			.invoke("dealloc", &[Value::I32(output_ptr as i32), Value::I32((output_len + 4) as i32)])
			.map_err(|e| ExtensionError::Invocation(format!("{} output dealloc failed: {:?}", label, e)))?;
		self.engine
			.invoke("dealloc", &[Value::I32(input_ptr), Value::I32(input_bytes.len() as i32)])
			.map_err(|e| ExtensionError::Invocation(format!("{} input dealloc failed: {:?}", label, e)))?;

		Ok(output)
	}
}

pub fn invoke_extern_wasm_module(
	wasm_bytes: &[u8],
	function_name: &str,
	input_bytes: &[u8],
	label: &str,
) -> Result<Vec<u8>, ExtensionError> {
	ExternWasmModule::load(wasm_bytes, label)?.instance()?.call(function_name, input_bytes)
}
