// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	fmt::Display,
	fs::File,
	mem::ManuallyDrop,
	path::{Path, PathBuf},
};

use libloading::{Library, Symbol};
use object::{
	File as ObjectFile, Object,
	read::{NameOrOrdinal, ReadCache},
};

use crate::error::ExtensionError;

pub struct ExternLoad {
	libraries: HashMap<PathBuf, ManuallyDrop<Library>>,
}

impl ExternLoad {
	pub fn new() -> Self {
		Self {
			libraries: HashMap::new(),
		}
	}

	pub fn load(&mut self, path: &Path) -> Result<(), ExtensionError> {
		if !self.libraries.contains_key(path) {
			// SAFETY: loading runs the object's initializers; only trusted paths reach here.
			let lib = unsafe {
				Library::new(path).map_err(|e| {
					ExtensionError::ExternError(format!(
						"Failed to load library {}: {}",
						path.display(),
						e
					))
				})?
			};
			self.libraries.insert(path.to_path_buf(), ManuallyDrop::new(lib));
		}
		Ok(())
	}

	pub fn library(&mut self, path: &Path) -> Result<&Library, ExtensionError> {
		self.load(path)?;
		self.libraries
			.get(path)
			.map(|library| &**library)
			.ok_or_else(|| ExtensionError::ExternError(format!("library not loaded: {}", path.display())))
	}

	pub fn get(&self, path: &Path) -> Option<&Library> {
		self.libraries.get(path).map(|library| &**library)
	}

	pub fn remove(&mut self, path: &Path) {
		if let Some(library) = self.libraries.remove(path) {
			drop(ManuallyDrop::into_inner(library));
		}
	}

	pub fn check_magic(&mut self, path: &Path, symbol_name: &[u8], expected: u32) -> Result<bool, ExtensionError> {
		if !self.libraries.contains_key(path) && !exports_symbol(path, symbol_name)? {
			return Ok(false);
		}

		let library = self.library(path)?;

		// SAFETY: the ABI declares the magic symbol with this signature; Symbol borrows the library.
		let magic_result: Result<Symbol<extern "C" fn() -> u32>, _> = unsafe { library.get(symbol_name) };

		match magic_result {
			Ok(magic_fn) => {
				let magic = magic_fn();
				Ok(magic == expected)
			}
			Err(_) => {
				self.remove(path);
				Ok(false)
			}
		}
	}
}

pub fn exports_symbol(path: &Path, symbol_name: &[u8]) -> Result<bool, ExtensionError> {
	let name = symbol_name.strip_suffix(b"\0").unwrap_or(symbol_name);
	let read_error = |e: &dyn Display| {
		ExtensionError::ExternError(format!("Failed to read symbols of {}: {}", path.display(), e))
	};

	let file = File::open(path).map_err(|e| read_error(&e))?;
	let cache = ReadCache::new(file);
	let object = ObjectFile::parse(&cache).map_err(|e| read_error(&e))?;
	for export in object.exports().map_err(|e| read_error(&e))? {
		let export = export.map_err(|e| read_error(&e))?;
		if let NameOrOrdinal::Name(exported) = export.name() {
			if exported == name || exported.strip_prefix(b"_") == Some(name) {
				return Ok(true);
			}
		}
	}
	Ok(false)
}

impl Default for ExternLoad {
	fn default() -> Self {
		Self::new()
	}
}
