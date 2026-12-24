// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::ManuallyDrop, path::Path, sync::Arc};

use libloading::Library;
use reifydb_core::event::operator::OperatorShim;
use reifydb_extension::loader::extern_load::exports_symbol;
use reifydb_flow_host::{operator::PortOperator, shim::extern_c::ExternC};
use reifydb_sdk::{
	error::SdkError,
	flow::port::{
		GuestPort, GuestPortClient, OperatorDescriptor,
		shim::extern_c::{EXTERN_C_OPERATOR_ABI_TAG, EXTERN_C_OPERATOR_SYMBOL, ExternCTable},
	},
};
use reifydb_value::error::ValueError;
use tracing::warn;

use super::load_failed;
use crate::operator::registry::{CustomOperatorEntry, OperatorSource};

pub(crate) fn load(path: &Path) -> Result<Option<CustomOperatorEntry>, ValueError> {
	let symbol = EXTERN_C_OPERATOR_SYMBOL.as_bytes();
	if !exports_symbol(path, symbol).map_err(|error| load_failed(path, error.to_string()))? {
		warn!(
			"{} is skipped: it does not export the flow operator symbol {EXTERN_C_OPERATOR_SYMBOL}",
			path.display()
		);
		return Ok(None);
	}

	// SAFETY: loading runs the initializers of the object, and operators_dir holds only trusted files.
	let library = unsafe { Library::new(path) }.map_err(|error| load_failed(path, error.to_string()))?;
	let library = ManuallyDrop::new(library);
	// SAFETY: the symbol is the address of the static that export_operator! declares as an ExternCTable.
	let table = unsafe { library.get::<*const ExternCTable>(symbol) }
		.map(|table| *table)
		.map_err(|error| load_failed(path, error.to_string()))?;

	// SAFETY: the static starts with its u64 tag, and the library is never unloaded, because guests made from the
	// table run its code until the last flow is gone and leave thread locals and statics behind in it.
	let (table, descriptor) = unsafe { open(table) }.map_err(|error| load_failed(path, error.to_string()))?;

	Ok(Some(CustomOperatorEntry {
		descriptor,
		source: OperatorSource::Plugin {
			shim: OperatorShim::ExternC,
			abi: EXTERN_C_OPERATOR_ABI_TAG,
			path: path.to_path_buf(),
		},
		factory: Arc::new(move |operator, params, with| {
			// SAFETY: open accepted this table and it stays loaded for the life of the process.
			let guest = unsafe { guest(table) }?;
			Ok(Box::new(PortOperator::create(guest, operator, params, with)?))
		}),
	}))
}

/// # Safety
/// `table` must be zero or keep the contract of [`ExternC::new`] for the life of the process.
pub(crate) unsafe fn open(table: *const ExternCTable) -> Result<(&'static ExternCTable, OperatorDescriptor), SdkError> {
	if table.is_null() {
		return Err(SdkError::Other(format!(
			"the flow operator symbol {EXTERN_C_OPERATOR_SYMBOL} has no address"
		)));
	}
	// SAFETY: table has an address, and the caller guarantees the rest.
	let descriptor = unsafe { guest(table) }?.describe()?;
	// SAFETY: the guest exists, so the tag matched and the caller guarantees a whole table that stays loaded.
	Ok((unsafe { &*table }, descriptor))
}

/// # Safety
/// `table` must keep the contract of [`ExternC::new`] for the life of the guest.
unsafe fn guest(table: *const ExternCTable) -> Result<GuestPortClient<ExternC>, SdkError> {
	Ok(GuestPortClient {
		// SAFETY: the caller guarantees the contract of ExternC::new.
		transport: unsafe { ExternC::new(table) }?,
	})
}
