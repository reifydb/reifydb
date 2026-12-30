// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use std::{fs, path::Path};

#[test]
fn every_copied_file_names_its_origin() {
	// These files are taken over in part, and without their origin they break the license terms.
	for path in [
		"document/mod.rs",
		"document/executable.rs",
		"document/position.rs",
		"document/service.rs",
		"document/value.rs",
		"parse/error.rs",
		"parse/string.rs",
	] {
		let text = fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src").join(path)).unwrap();
		for line in [
			"This file includes and modifies code from the async-graphql project",
			" 7.2.1, src/",
			"originally licensed under the MIT License or the Apache License, Version 2.0.",
			"sunli, Koxiaet",
		] {
			assert!(text.contains(line), "{path} lacks {line:?}");
		}
	}
}
