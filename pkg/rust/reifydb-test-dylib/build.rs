// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{env, fs, path::PathBuf};

const EXPORTS: &[&str] = &["sqlite3_*"];

fn main() {
	println!("cargo:rerun-if-changed=build.rs");
	println!("cargo::rustc-check-cfg=cfg(reifydb_test_dylib)");
	if env::var_os("CARGO_CFG_REIFYDB_TEST_DYLIB").is_none() {
		return;
	}
	let out = PathBuf::from(env::var("OUT_DIR").expect("cargo sets OUT_DIR for build scripts"));
	let script = out.join("c-exports.ver");
	let names: String = EXPORTS.iter().map(|name| format!("\t\t{name};\n")).collect();
	fs::write(&script, format!("{{\n\tglobal:\n{names}}};\n")).expect("the export list is written to OUT_DIR");
	println!("cargo:rustc-link-arg=-Wl,--version-script={}", script.display());
	println!("cargo:rustc-link-arg=-Wl,-Bsymbolic");
}
