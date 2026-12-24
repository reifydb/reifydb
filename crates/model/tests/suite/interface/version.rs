// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::version::{ComponentType, SystemVersion};

#[test]
fn a_module_version_carries_exactly_what_its_crate_exports() {
	// Swapped name and version strings, or a non-module type, would list the crate wrongly in the system version
	// table.
	let version =
		SystemVersion::module("rql-syntax", "1.2.3", "ReifyDB Query Language tokenizer and parser module");
	assert_eq!(version.name, "rql-syntax");
	assert_eq!(version.version, "1.2.3");
	assert_eq!(version.description, "ReifyDB Query Language tokenizer and parser module");
	assert!(matches!(version.r#type, ComponentType::Module));
}
