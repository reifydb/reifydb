// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	ffi::OsStr,
	fs::read_dir,
	panic::{AssertUnwindSafe, catch_unwind},
	path::{Path, PathBuf},
};

use reifydb_runtime::fatal::describe_payload;
use reifydb_value::error::ValueError;
use tracing::{info, instrument};

use crate::{
	error::SubFlowError,
	operator::registry::{CustomOperatorEntry, CustomOperators},
};

mod extern_c;
mod wasm;

#[instrument(name = "flow::operator::load_plugins", level = "info", skip(operators), fields(dir = ?dir))]
pub(crate) fn load_plugins(dir: &Path, operators: &mut CustomOperators) -> Result<(), ValueError> {
	for path in plugin_files(dir)? {
		if let Some(entry) = load_plugin(&path)? {
			info!("loaded flow operator {} from {}", entry.descriptor.name, path.display());
			operators.register(entry);
		}
	}
	Ok(())
}

fn plugin_files(dir: &Path) -> Result<Vec<PathBuf>, ValueError> {
	let mut files = Vec::new();
	for entry in read_dir(dir).map_err(|error| load_failed(dir, error.to_string()))? {
		let path = entry.map_err(|error| load_failed(dir, error.to_string()))?.path();
		if path.is_file() {
			files.push(path);
		}
	}
	files.sort_unstable();
	Ok(files)
}

fn load_plugin(path: &Path) -> Result<Option<CustomOperatorEntry>, ValueError> {
	let load = match path.extension().and_then(OsStr::to_str) {
		Some("so" | "dylib") => extern_c::load,
		Some("wasm") => wasm::load,
		_ => return Ok(None),
	};
	catch_unwind(AssertUnwindSafe(|| load(path)))
		.unwrap_or_else(|payload: Box<dyn Any + Send>| Err(load_failed(path, describe_payload(&payload))))
}

fn load_failed(path: &Path, cause: String) -> ValueError {
	SubFlowError::LibraryLoadFailed {
		path: path.display().to_string(),
		cause,
	}
	.into()
}

#[cfg(test)]
pub(crate) mod tests;
