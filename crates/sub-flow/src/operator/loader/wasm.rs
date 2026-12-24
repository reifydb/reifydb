// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "wasm")]
use std::fs::read;
use std::path::Path;
#[cfg(feature = "wasm")]
use std::sync::Arc;

#[cfg(feature = "wasm")]
use reifydb_core::event::operator::OperatorShim;
#[cfg(feature = "wasm")]
use reifydb_flow_host::{operator::PortOperator, shim::wasm::WasmModule};
#[cfg(feature = "wasm")]
use reifydb_sdk::flow::port::{GuestPort, OPERATOR_PORT_ABI_TAG};
use reifydb_value::error::ValueError;

use super::load_failed;
use crate::operator::registry::CustomOperatorEntry;
#[cfg(feature = "wasm")]
use crate::operator::registry::OperatorSource;

#[cfg(feature = "wasm")]
pub(crate) fn load(path: &Path) -> Result<Option<CustomOperatorEntry>, ValueError> {
	let binary = read(path).map_err(|error| load_failed(path, error.to_string()))?;
	let module = WasmModule::load(&binary).map_err(|error| load_failed(path, error.to_string()))?;
	let descriptor = module
		.guest()
		.and_then(|mut guest| guest.describe())
		.map_err(|error| load_failed(path, error.to_string()))?;

	Ok(Some(CustomOperatorEntry {
		descriptor,
		source: OperatorSource::Plugin {
			shim: OperatorShim::Wasm,
			abi: OPERATOR_PORT_ABI_TAG,
			path: path.to_path_buf(),
		},
		factory: Arc::new(move |operator, params, with| {
			Ok(Box::new(PortOperator::create(module.guest()?, operator, params, with)?))
		}),
	}))
}

#[cfg(not(feature = "wasm"))]
pub(crate) fn load(path: &Path) -> Result<Option<CustomOperatorEntry>, ValueError> {
	Err(load_failed(path, "this build has no wasm operators, they need the cargo feature wasm".to_string()))
}
