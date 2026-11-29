// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use super::RustFile;

#[test]
fn a_changed_file_is_checked_only_inside_the_three_roots() {
	// Vendored and patched code is not ours to restyle, so it must never be read in either mode.
	assert!(Path::new("crates/store/src/tier/range/scan.rs").is_tracked_source());
	assert!(Path::new("bin/tidy/src/main.rs").is_tracked_source());
	assert!(Path::new("pkg/rust/reifydb/src/lib.rs").is_tracked_source());
	assert!(!Path::new("vendor/vortex-array/src/lib.rs").is_tracked_source());
	assert!(!Path::new("patch/datafusion-common/src/lib.rs").is_tracked_source());
	assert!(!Path::new("build.rs").is_tracked_source());
}

#[test]
fn a_changed_file_in_a_skipped_folder_is_not_checked() {
	// The incremental mode must skip exactly what the full walk skips, otherwise the two modes disagree.
	assert!(!Path::new("crates/store/target/debug/build/out.rs").is_tracked_source());
	assert!(!Path::new("pkg/typescript/node_modules/pkg/src/lib.rs").is_tracked_source());
	assert!(!Path::new("crates/store/.cache/lib.rs").is_tracked_source());
}

#[test]
fn a_changed_file_that_is_not_rust_is_not_checked() {
	// A manifest or a readme handed to the parser would stop the run as a parse error.
	assert!(!Path::new("crates/store/Cargo.toml").is_tracked_source());
	assert!(!Path::new("crates/store/readme.md").is_tracked_source());
	assert!(!Path::new("crates/store/src/rs").is_tracked_source());
}
