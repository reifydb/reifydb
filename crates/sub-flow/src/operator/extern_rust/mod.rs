// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	path::{Path, PathBuf},
	sync::OnceLock,
};

use libloading::Symbol;
use reifydb_core::{
	common::{OperatorClass, WindowRequirements},
	interface::catalog::flow::OperatorId,
	operator_with::ApplyWith,
};
use reifydb_extension::loader::extern_load::ExternLoad;
use reifydb_flow_async::operator::BoxedHostOperator;
use reifydb_runtime::sync::rwlock::RwLock;
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	value::{
		constraint::TypeConstraint,
		value_type::interned::{
			TypeTableHooks, host_type_table_hooks, install_type_table as install_host_type_table,
			type_table_installed,
		},
	},
};

use crate::error::SubFlowError;

pub const EXTERN_RUST_OPERATOR_MAGIC: u32 = 0x5244_424E;

pub const EXTERN_RUST_ABI_TAG: u32 = 0x0309;

pub type ExternRustOperatorCreateFn =
	fn(OperatorId, &ExtensionParams, &ApplyWith) -> Result<BoxedHostOperator, ValueError>;

pub type ExternRustInstallTypeTableFn = extern "C" fn(&'static TypeTableHooks);

pub type ExternRustTypeTableHooks = TypeTableHooks;

pub type ExternRustOperatorId = OperatorId;

pub type ExternRustExtensionParams = ExtensionParams;

pub type ExternRustApplyWith = ApplyWith;

pub type ExternRustOperatorCreateResult = Result<BoxedHostOperator, ValueError>;

pub struct ExternRustOperatorColumn {
	pub name: String,
	pub field_type: TypeConstraint,
	pub description: String,
	pub dictionary_of: Option<String>,
}

pub struct ExternRustOperatorDescriptor {
	pub abi_tag: u32,
	pub name: String,
	pub version: String,
	pub description: String,
	pub capabilities: u32,
	pub input_columns: Vec<ExternRustOperatorColumn>,
	pub output_columns: Vec<ExternRustOperatorColumn>,
	pub class: OperatorClass,
	pub window: WindowRequirements,
	pub unmanaged_because: Option<&'static str>,
}

pub fn extern_rust_operator_magic() -> u32 {
	EXTERN_RUST_OPERATOR_MAGIC
}

pub fn install_type_table(hooks: &'static TypeTableHooks) {
	install_host_type_table(hooks);
}

pub fn assert_type_table_installed() {
	assert!(
		type_table_installed(),
		"an extern-Rust operator library was entered before the host installed its type table through reifydb_install_type_table"
	);
}

#[macro_export]
macro_rules! extern_rust_operator_exports {
	(descriptor: $descriptor:path, create: $create:path $(,)?) => {
		#[unsafe(no_mangle)]
		pub extern "C" fn reifydb_extern_rust_operator_magic() -> u32 {
			$crate::operator::extern_rust::extern_rust_operator_magic()
		}

		#[unsafe(no_mangle)]
		pub extern "C" fn reifydb_install_type_table(
			hooks: &'static $crate::operator::extern_rust::ExternRustTypeTableHooks,
		) {
			$crate::operator::extern_rust::install_type_table(hooks);
		}

		#[unsafe(no_mangle)]
		pub fn reifydb_extern_rust_operator_descriptor()
		-> $crate::operator::extern_rust::ExternRustOperatorDescriptor {
			$crate::operator::extern_rust::assert_type_table_installed();
			$descriptor()
		}

		#[unsafe(no_mangle)]
		pub fn reifydb_extern_rust_operator_create(
			operator_id: $crate::operator::extern_rust::ExternRustOperatorId,
			config: &$crate::operator::extern_rust::ExternRustExtensionParams,
			with: &$crate::operator::extern_rust::ExternRustApplyWith,
		) -> $crate::operator::extern_rust::ExternRustOperatorCreateResult {
			$crate::operator::extern_rust::assert_type_table_installed();
			$create(operator_id, config, with)
		}
	};
}

pub fn check_extern_rust_abi_tag(abi_tag: u32) -> Result<(), ValueError> {
	if abi_tag != EXTERN_RUST_ABI_TAG {
		return Err(ValueError::from(SubFlowError::AbiTagMismatch {
			plugin: abi_tag,
			host: EXTERN_RUST_ABI_TAG,
		}));
	}
	Ok(())
}

pub struct LoadedExternRustOperatorInfo {
	pub operator: String,
	pub library_path: PathBuf,
	pub abi_tag: u32,
	pub version: String,
	pub description: String,
	pub input_columns: Vec<ExternRustOperatorColumn>,
	pub output_columns: Vec<ExternRustOperatorColumn>,
	pub capabilities: u32,
	pub class: OperatorClass,
	pub window: WindowRequirements,
	pub unmanaged_because: Option<&'static str>,
}

static GLOBAL_EXTERN_RUST_OPERATOR_LOADER: OnceLock<RwLock<ExternRustOperatorLoader>> = OnceLock::new();

pub fn extern_rust_operator_loader() -> &'static RwLock<ExternRustOperatorLoader> {
	GLOBAL_EXTERN_RUST_OPERATOR_LOADER.get_or_init(|| RwLock::new(ExternRustOperatorLoader::new()))
}

pub struct ExternRustOperatorLoader {
	cache: ExternLoad,
	operator_paths: HashMap<String, PathBuf>,
}

impl ExternRustOperatorLoader {
	fn new() -> Self {
		Self {
			cache: ExternLoad::new(),
			operator_paths: HashMap::new(),
		}
	}

	fn load_library(&mut self, path: &Path) -> Result<bool, ValueError> {
		let loaded = self
			.cache
			.check_magic(path, b"reifydb_extern_rust_operator_magic\0", EXTERN_RUST_OPERATOR_MAGIC)
			.map_err(|e| {
				ValueError::from(SubFlowError::LibraryLoadFailed {
					path: path.display().to_string(),
					cause: e.to_string(),
				})
			})?;
		if loaded {
			self.install_type_table(path)?;
		}
		Ok(loaded)
	}

	fn install_type_table(&self, path: &Path) -> Result<(), ValueError> {
		let library = self.cache.get(path).ok_or_else(|| {
			ValueError::from(SubFlowError::LibraryNotLoaded {
				path: path.display().to_string(),
			})
		})?;

		// SAFETY: the magic matched, so the export macro declared this signature; &self keeps it mapped.
		let install: ExternRustInstallTypeTableFn = unsafe {
			let install_symbol: Symbol<ExternRustInstallTypeTableFn> =
				library.get(b"reifydb_install_type_table\0").map_err(|e| {
					ValueError::from(SubFlowError::SymbolNotFound {
						symbol: "reifydb_install_type_table",
						cause: e.to_string(),
					})
				})?;
			*install_symbol
		};
		install(host_type_table_hooks());
		Ok(())
	}

	fn descriptor(&self, path: &Path) -> Result<ExternRustOperatorDescriptor, ValueError> {
		let library = self.cache.get(path).ok_or_else(|| {
			ValueError::from(SubFlowError::LibraryNotLoaded {
				path: path.display().to_string(),
			})
		})?;

		// SAFETY: load_library accepted this path only after the extern-Rust operator magic symbol
		// matched, so the object was built against this crate and declares the descriptor symbol with
		// this signature; Symbol borrows library, which stays loaded for the call.
		let descriptor = unsafe {
			let get_descriptor: Symbol<fn() -> ExternRustOperatorDescriptor> =
				library.get(b"reifydb_extern_rust_operator_descriptor\0").map_err(|e| {
					ValueError::from(SubFlowError::SymbolNotFound {
						symbol: "reifydb_extern_rust_operator_descriptor",
						cause: e.to_string(),
					})
				})?;
			get_descriptor()
		};

		check_extern_rust_abi_tag(descriptor.abi_tag)?;

		Ok(descriptor)
	}

	pub fn register_operator(&mut self, path: &Path) -> Result<Option<LoadedExternRustOperatorInfo>, ValueError> {
		if !self.load_library(path)? {
			return Ok(None);
		}

		let descriptor = self.descriptor(path)?;
		self.operator_paths.insert(descriptor.name.clone(), path.to_path_buf());

		Ok(Some(loaded_info(descriptor, path)))
	}

	pub fn has_operator(&self, operator: &str) -> bool {
		self.operator_paths.contains_key(operator)
	}

	pub fn create_operator_by_name(
		&mut self,
		operator: &str,
		operator_id: OperatorId,
		params: &ExtensionParams,
		with: &ApplyWith,
	) -> Result<BoxedHostOperator, ValueError> {
		let path = self
			.operator_paths
			.get(operator)
			.ok_or_else(|| {
				ValueError::from(SubFlowError::OperatorNotFound {
					operator: operator.to_string(),
				})
			})?
			.clone();

		if !self.load_library(&path)? {
			return Err(ValueError::from(SubFlowError::LibraryNotLoaded {
				path: operator.to_string(),
			}));
		}

		self.descriptor(&path)?;

		let library = self.cache.library(&path).map_err(|_| {
			ValueError::from(SubFlowError::LibraryNotLoaded {
				path: operator.to_string(),
			})
		})?;
		// SAFETY: load_library and descriptor accepted this path, so the object was built against this
		// crate and declares the create symbol with this signature; the copied-out pointer is called
		// before this method returns, while &mut self still holds the cache entry that keeps it mapped.
		let create: ExternRustOperatorCreateFn = unsafe {
			let create_symbol: Symbol<ExternRustOperatorCreateFn> =
				library.get(b"reifydb_extern_rust_operator_create\0").map_err(|e| {
					ValueError::from(SubFlowError::SymbolNotFound {
						symbol: "reifydb_extern_rust_operator_create",
						cause: e.to_string(),
					})
				})?;
			*create_symbol
		};

		create(operator_id, params, with)
	}
}

fn loaded_info(descriptor: ExternRustOperatorDescriptor, path: &Path) -> LoadedExternRustOperatorInfo {
	LoadedExternRustOperatorInfo {
		operator: descriptor.name,
		library_path: path.to_path_buf(),
		abi_tag: descriptor.abi_tag,
		version: descriptor.version,
		description: descriptor.description,
		input_columns: descriptor.input_columns,
		output_columns: descriptor.output_columns,
		capabilities: descriptor.capabilities,
		class: descriptor.class,
		window: descriptor.window,
		unmanaged_because: descriptor.unmanaged_because,
	}
}

impl Default for ExternRustOperatorLoader {
	fn default() -> Self {
		Self::new()
	}
}

#[cfg(test)]
mod tests;
