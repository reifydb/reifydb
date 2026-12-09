// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "wasm")]

use std::{fs, path::Path};

use reifydb_extension::{
	function::extern_wasm::loader::register_extern_wasm_scalar_functions_from_dir,
	loader::extern_wasm::ExternWasmModule,
	procedure::extern_wasm::loader::register_extern_wasm_procedures_from_dir,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_sdk::common::extern_wasm::types::{WASM_FUNCTION_ABI_TAG, WASM_PROCEDURE_ABI_TAG};

const BURN_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (global $heap (mut i32) (i32.const 1024))

  (func $alloc (export "alloc") (param $size i32) (result i32)
    (local $ptr i32)
    (local.set $ptr (global.get $heap))
    (global.set $heap (i32.add (global.get $heap) (local.get $size)))
    (local.get $ptr))

  (func (export "dealloc") (param i32) (param i32))

  (func (export "burn") (param $ptr i32) (param $len i32) (result i32)
    (local $n i32) (local $out i32)
    (local.set $n (i32.load (local.get $ptr)))
    (block $done (loop $spin
      (br_if $done (i32.eqz (local.get $n)))
      (local.set $n (i32.sub (local.get $n) (i32.const 1)))
      (br $spin)))
    (local.set $out (call $alloc (i32.const 4)))
    (i32.store (local.get $out) (i32.const 0))
    (local.get $out)))
"#;

fn burn_module() -> ExternWasmModule {
	let bytes = wat::parse_str(BURN_WAT).expect("burn module must parse");
	ExternWasmModule::load(&bytes, "WASM test 'burn'").expect("burn module must load")
}

#[test]
fn each_wasm_call_gets_the_full_fuel_budget_and_only_the_call_that_exceeds_it_fails() {
	// Two 5.6M-fuel calls must both pass on one instance, otherwise the 10M budget is shared instead of refilled
	// per call.
	let module = burn_module();
	let mut instance = module.instance().expect("instance must start");

	for call in 0..2 {
		let result = instance.call("burn", &700_000u32.to_le_bytes());
		assert!(
			result.is_ok(),
			"call {call} stays under the per-call budget and must pass: {:?}",
			result.err()
		);
	}

	// A 16M-fuel call must fail itself, never pass and leave the overrun to a later call.
	let err = instance
		.call("burn", &2_000_000u32.to_le_bytes())
		.expect_err("a call that burns past the per-call budget must fail");
	assert!(err.to_string().contains("burn call failed"), "the failure must be the over-budget call itself: {err}");
}

fn tagged_module(tag: Option<u32>) -> Vec<u8> {
	let tag_export = match tag {
		Some(tag) => format!("(func (export \"abi_tag\") (result i32) (i32.const {}))", tag as i32),
		None => String::new(),
	};
	wat::parse_str(format!(r#"
		(module
		  (memory (export "memory") 1)
		  (func (export "alloc") (param i32) (result i32) (i32.const 1024))
		  (func (export "dealloc") (param i32) (param i32))
		  {tag_export})
		"#))
	.expect("tagged module must parse")
}

fn load_error(load: fn(&Path) -> Result<(), String>, tag: Option<u32>) -> Option<String> {
	let dir = tempfile::tempdir().expect("temp dir");
	fs::write(dir.path().join("probe.wasm"), tagged_module(tag)).expect("write module");
	load(dir.path()).err()
}

fn load_procedures(dir: &Path) -> Result<(), String> {
	let routines = register_extern_wasm_procedures_from_dir(dir, Routines::builder())
		.map_err(|e| format!("{e:?}"))?
		.configure();
	assert!(routines.get_procedure("probe").is_some(), "a loaded procedure must be registered");
	Ok(())
}

fn load_functions(dir: &Path) -> Result<(), String> {
	let routines = register_extern_wasm_scalar_functions_from_dir(dir, Routines::builder())
		.map_err(|e| format!("{e:?}"))?
		.configure();
	assert!(routines.get_function("probe").is_some(), "a loaded function must be registered");
	Ok(())
}

#[test]
fn a_wasm_module_without_the_abi_tag_or_with_a_wrong_one_fails_to_load_with_the_tag_message() {
	// Each kind must load only with its own tag, otherwise a module built for another ABI runs and reads garbage.
	let kinds: [(&str, fn(&Path) -> Result<(), String>, u32, u32); 2] = [
		("procedure", load_procedures, WASM_PROCEDURE_ABI_TAG, WASM_FUNCTION_ABI_TAG),
		("function", load_functions, WASM_FUNCTION_ABI_TAG, WASM_PROCEDURE_ABI_TAG),
	];
	for (kind, load, own, other) in kinds {
		assert_eq!(load_error(load, Some(own)), None, "a {kind} with its own tag must load");

		let expects = format!("host expects {:#06x}", own);
		let shape = format!("extern-WASM {kind} ABI tag mismatch");

		let wrong = load_error(load, Some(other)).expect("a wrong tag must fail the load");
		assert!(wrong.contains(&shape), "wrong tag message must name the mismatch: {wrong}");
		assert!(wrong.contains(&format!("module reports {:#06x}", other)), "must name the module tag: {wrong}");
		assert!(wrong.contains(&expects), "must name the host tag: {wrong}");

		let missing = load_error(load, None).expect("a missing tag must fail the load");
		assert!(missing.contains(&shape), "missing tag message must name the mismatch: {missing}");
		assert!(missing.contains("module reports no tag"), "must say the module has no tag: {missing}");
		assert!(missing.contains(&expects), "must name the host tag: {missing}");
	}
}

const COUNTED_HEAP_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (global $heap (mut i32) (i32.const 1024))
  (global $live (mut i32) (i32.const 0))

  (func $alloc (export "alloc") (param $size i32) (result i32)
    (local $ptr i32) (local $end i32) (local $have i32)
    (if (i32.eqz (global.get $live)) (then (global.set $heap (i32.const 1024))))
    (local.set $ptr (global.get $heap))
    (local.set $end (i32.add (local.get $ptr) (local.get $size)))
    (local.set $have (i32.mul (memory.size) (i32.const 65536)))
    (if (i32.gt_u (local.get $end) (local.get $have))
      (then
        (if (i32.eq
              (memory.grow (i32.add (i32.shr_u (i32.sub (local.get $end) (local.get $have)) (i32.const 16)) (i32.const 1)))
              (i32.const -1))
          (then unreachable))))
    (global.set $heap (local.get $end))
    (global.set $live (i32.add (global.get $live) (local.get $size)))
    (local.get $ptr))

  (func (export "dealloc") (param $ptr i32) (param $size i32)
    (global.set $live (i32.sub (global.get $live) (local.get $size))))

  (func (export "echo") (param $ptr i32) (param $len i32) (result i32)
    (local $out i32)
    (local.set $out (call $alloc (i32.add (local.get $len) (i32.const 4))))
    (i32.store (local.get $out) (local.get $len))
    (memory.copy (i32.add (local.get $out) (i32.const 4)) (local.get $ptr) (local.get $len))
    (local.get $out))

  (func (export "pages") (param $ptr i32) (param $len i32) (result i32)
    (local $out i32)
    (local.set $out (call $alloc (i32.const 8)))
    (i32.store (local.get $out) (i32.const 4))
    (i32.store (i32.add (local.get $out) (i32.const 4)) (memory.size))
    (local.get $out)))
"#;

#[test]
fn ten_thousand_calls_on_one_instance_keep_guest_memory_flat() {
	// The host must free input and output, exactly 4 + len bytes for output, otherwise the heap grows to the
	// 256-page cap and traps.
	let bytes = wat::parse_str(COUNTED_HEAP_WAT).expect("counted heap module must parse");
	let module = ExternWasmModule::load(&bytes, "WASM test 'counted heap'").expect("counted heap module must load");
	let mut instance = module.instance().expect("instance must start");
	let input = vec![7u8; 4096];

	assert_eq!(instance.call("echo", &input).expect("first call"), input);
	let pages_after_first = instance.call("pages", &[0]).expect("pages after first call");

	for call in 1..10_000 {
		let output = instance.call("echo", &input).unwrap_or_else(|e| panic!("call {call} must not trap: {e}"));
		assert_eq!(output, input, "call {call} must echo its input");
	}

	let pages_after_last = instance.call("pages", &[0]).expect("pages after last call");
	assert_eq!(pages_after_last, pages_after_first, "guest memory must stay flat over 10000 calls");
}
