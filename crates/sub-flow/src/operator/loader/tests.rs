// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "wasm")]
use std::{any::type_name, fmt::Write, path::PathBuf};
use std::{
	env::current_exe,
	fs::{create_dir, write},
	os::unix::fs::symlink,
	path::Path,
	ptr::null,
};

#[cfg(feature = "wasm")]
use reifydb_sdk::flow::{
	operator::OperatorMetadata,
	port::{
		GuestPort, GuestPortReply, OPERATOR_PORT_ABI_TAG,
		message::reply,
		shim::{Shim, in_process::InProcess},
	},
};
use reifydb_sdk::{
	error::SdkError,
	flow::{
		operator::{kind::Mounted, sample::Counter},
		port::{
			OperatorDescriptor,
			shim::extern_c::{EXTERN_C_OPERATOR_ABI_TAG, EXTERN_C_OPERATOR_SYMBOL, ExternCTable},
		},
	},
};
#[cfg(feature = "wasm")]
use reifydb_testing::{db::TestDb, prelude::*};
use tempfile::{TempDir, tempdir};
use tracing::Level;
#[cfg(feature = "wasm")]
use wat::parse_str;

use super::{extern_c::open, load_plugins, plugin_files};
#[cfg(feature = "wasm")]
use crate::operator::registry::OperatorSource;
use crate::operator::registry::{CustomOperators, tests::logged};

pub(crate) fn open_table(table: &ExternCTable) -> Result<OperatorDescriptor, SdkError> {
	// SAFETY: the table comes from ExternCTable::of of this binary, and only the descriptor leaves this function.
	unsafe { open(table) }.map(|(_, descriptor)| descriptor)
}

fn load_error(dir: &TempDir) -> String {
	load_plugins(dir.path(), &mut CustomOperators::default()).expect_err("the start must stop").to_string()
}

fn assert_stops_naming(dir: &TempDir, file: &str) -> String {
	let error = load_error(dir);
	let path = dir.path().join(file).display().to_string();
	assert!(error.contains(&path), "{error} must name {path}");
	error
}

#[test]
fn files_are_read_in_name_order_whatever_order_they_were_created_in() {
	// Without the sort the winner of a name is up to the file system, which may list newest or oldest first.
	let dir = tempdir().unwrap();
	let names: Vec<String> = (0..64).map(|index| format!("{index:02}.wasm")).collect();
	for index in 0..names.len() {
		write(dir.path().join(&names[index * 37 % names.len()]), "").unwrap();
	}
	let expected: Vec<_> = names.iter().map(|name| dir.path().join(name)).collect();
	assert_eq!(plugin_files(dir.path()).unwrap(), expected);
}

#[test]
fn an_operators_dir_that_cannot_be_read_stops_the_start() {
	let error = load_plugins(Path::new("/no/such/operators"), &mut CustomOperators::default()).unwrap_err();
	assert!(error.to_string().contains("/no/such/operators"), "{error}");
}

#[test]
fn other_files_and_directories_are_ignored_without_a_log() {
	let dir = tempdir().unwrap();
	write(dir.path().join("notes.txt"), "not a plugin").unwrap();
	create_dir(dir.path().join("nested.so")).unwrap();
	let mut operators = CustomOperators::default();
	let logs = logged(|| load_plugins(dir.path(), &mut operators).unwrap());
	assert_eq!(logs, []);
	assert_eq!(operators.iter().count(), 0);
}

#[test]
fn a_library_without_the_operator_symbol_is_skipped_with_one_warning() {
	// A procedure library may share the directory, so it must never stop the start.
	let dir = tempdir().unwrap();
	let path = dir.path().join("procedure.so");
	symlink(current_exe().unwrap(), &path).unwrap();
	let mut operators = CustomOperators::default();
	let logs = logged(|| load_plugins(dir.path(), &mut operators).unwrap());

	let [(Level::WARN, text)] = logs.as_slice() else {
		panic!("the skipped library must leave exactly one warning, got {logs:?}");
	};
	assert!(text.contains(&path.display().to_string()) && text.contains(EXTERN_C_OPERATOR_SYMBOL), "{text}");
	assert_eq!(operators.iter().count(), 0);
}

#[test]
fn a_file_that_is_no_library_stops_the_start() {
	let dir = tempdir().unwrap();
	write(dir.path().join("broken.so"), "not an object file").unwrap();
	assert_stops_naming(&dir, "broken.so");
}

#[test]
fn a_table_of_another_abi_or_without_an_address_is_refused() {
	let mut table = ExternCTable::of::<Mounted<Counter>>();
	assert!(open_table(&table).is_ok());
	table.abi_tag ^= 1;
	let error = open_table(&table).unwrap_err().to_string();
	assert!(error.contains(&format!("{EXTERN_C_OPERATOR_ABI_TAG:#018x}")), "{error}");

	// SAFETY: open answers a table without an address with an error and never reads it.
	let error = unsafe { open(null()) }.map(|_| ()).unwrap_err().to_string();
	assert!(error.contains(EXTERN_C_OPERATOR_SYMBOL), "{error}");
}

#[cfg(not(feature = "wasm"))]
#[test]
fn a_wasm_file_in_a_build_without_wasm_stops_the_start_and_names_the_feature() {
	let dir = tempdir().unwrap();
	write(dir.path().join("plugin.wasm"), "\0asm").unwrap();
	let error = assert_stops_naming(&dir, "plugin.wasm");
	assert!(error.contains("cargo feature wasm"), "{error}");
}

#[cfg(feature = "wasm")]
fn wasm_guest(tag: u64, call: &str, bytes: &[u8]) -> Vec<u8> {
	let mut data = String::new();
	for byte in bytes {
		write!(data, "\\{byte:02x}").unwrap();
	}
	parse_str(format!(
		r#"(module
			(memory (export "memory") 1)
			(data (i32.const 1024) "{data}")
			(func (export "abi_tag") (result i64) (i64.const {}))
			(func (export "alloc") (param i32) (result i32) (i32.const 32768))
			(func (export "dealloc") (param i32 i32))
			(func (export "call") (param i32 i32) (result i64) {call}))"#,
		tag as i64
	))
	.unwrap()
}

#[cfg(feature = "wasm")]
fn describing_guest(version: &str) -> Vec<u8> {
	let mut descriptor = InProcess.guest::<Mounted<Counter>>().describe().unwrap();
	descriptor.version = version.to_string();
	let bytes = reply(0, Ok(GuestPortReply::Describe(descriptor))).unwrap();
	let piece = (1024u64 << 32) | bytes.len() as u64;
	wasm_guest(OPERATOR_PORT_ABI_TAG, &format!("(i64.const {piece})"), &bytes)
}

#[cfg(feature = "wasm")]
fn twin_plugins() -> (TempDir, PathBuf, PathBuf) {
	let dir = tempdir().unwrap();
	let (first, second) = (dir.path().join("a.wasm"), dir.path().join("b.wasm"));
	write_plugin(&second, "from b");
	write_plugin(&first, "from a");
	(dir, first, second)
}

#[cfg(feature = "wasm")]
fn write_plugin(path: &Path, version: &str) {
	write(path, describing_guest(version)).unwrap();
}

#[cfg(feature = "wasm")]
#[test]
fn of_two_plugins_with_one_name_the_first_file_name_wins_and_the_other_is_logged_once() {
	let (dir, first, second) = twin_plugins();
	let mut operators = CustomOperators::default();
	let logs = logged(|| {
		load_plugins(dir.path(), &mut operators).unwrap();
		operators.report_skipped();
	});

	let winner = operators.get(Counter::NAME).unwrap();
	assert_eq!(winner.descriptor.version, "from a");
	assert!(matches!(&winner.source, OperatorSource::Plugin { path, .. } if *path == first));
	let [(Level::ERROR, text)] = logs.as_slice() else {
		panic!("the skipped plugin must leave exactly one error, got {logs:?}");
	};
	for path in [&first, &second] {
		assert!(text.contains(&path.display().to_string()), "{text} must name {}", path.display());
	}
}

#[cfg(feature = "wasm")]
#[test]
fn a_native_operator_wins_over_a_plugin_of_the_same_name() {
	// Loading the plugins first would let any file in the directory replace an operator of the application.
	let (dir, first, second) = twin_plugins();
	let operators_dir = dir.path().to_path_buf();
	let mut db = None;
	let logs = logged(|| {
		db = Some(TestDb::builder()
			.running_clock()
			.with_flow(move |flow| flow.operators_dir(operators_dir).register_operator::<Counter>())
			.memory())
	});
	assert_listed(&db.unwrap(), "native");

	let skipped: Vec<_> = logs.iter().filter(|(_, text)| text.contains("is skipped")).collect();
	assert_eq!(skipped.len(), 2, "each skipped plugin must leave exactly one error, got {logs:?}");
	for ((level, text), path) in skipped.into_iter().zip([first, second]) {
		assert_eq!(*level, Level::ERROR);
		let named = [path.display().to_string(), type_name::<Mounted<Counter>>().to_string()];
		assert!(named.iter().all(|name| text.contains(name)), "{text} must name {named:?}");
	}
}

#[cfg(feature = "wasm")]
#[test]
fn a_loaded_plugin_is_in_the_operator_catalog_once() {
	let (dir, ..) = twin_plugins();
	let operators_dir = dir.path().to_path_buf();
	let db = TestDb::builder().running_clock().with_flow(move |flow| flow.operators_dir(operators_dir)).memory();
	assert_listed(&db, "wasm");
}

#[cfg(feature = "wasm")]
fn assert_listed(db: &TestDb, shim: &str) {
	let libraries = "FROM system::flow::operator::libraries FILTER { operator_name == 'counter'";
	assert_eq!(db.row_count(&format!("{libraries} }}")), 1);
	assert_eq!(db.row_count(&format!("{libraries} and shim == '{shim}' }}")), 1);
}

#[cfg(feature = "wasm")]
#[test]
fn a_wasm_file_that_cannot_serve_an_operator_stops_the_start() {
	let guests = [
		("broken.wasm", b"not a module".to_vec()),
		("other_abi.wasm", wasm_guest(7, "(i64.const 0)", &[])),
		("no_descriptor.wasm", wasm_guest(OPERATOR_PORT_ABI_TAG, "(unreachable)", &[])),
	];
	for (file, binary) in guests {
		let dir = tempdir().unwrap();
		write(dir.path().join(file), binary).unwrap();
		assert_stops_naming(&dir, file);
	}
}
