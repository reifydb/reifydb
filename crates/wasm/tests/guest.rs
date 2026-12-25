// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "runtime")]

use std::panic::{AssertUnwindSafe, catch_unwind};

use reifydb_wasm::{
	LoadError,
	guest::{GuestInstance, GuestLimits, GuestModule},
	instructions::Instructions,
	memory_bytes::MemoryBytes,
	module::Trap,
	stack_size::StackSize,
};

const TAG: u64 = 0xfedc_ba98_7654_3210;
const PAGE: usize = 65_536;
const LIMITS: GuestLimits = GuestLimits {
	instructions: Instructions::new(1_000_000),
	memory: MemoryBytes::new(64 * PAGE),
	message: MemoryBytes::new(8 * PAGE),
	stack: StackSize::new(256 * 1024),
};
const RELAY: &str = "(call $host_call (local.get $at) (local.get $len))";

fn abi_tag() -> String {
	format!("(func (export \"abi_tag\") (result i64) (i64.const {}))", TAG as i64)
}

fn alloc() -> &'static str {
	r#"(func $alloc (export "alloc") (param $len i32) (result i32)
		(local $at i32)
		(local.set $at (global.get $next))
		(global.set $next (i32.add (local.get $at) (local.get $len)))
		(block $fits
			(br_if $fits (i32.le_u (global.get $next) (i32.mul (memory.size) (i32.const 65536))))
			(drop (memory.grow (i32.add (i32.div_u (local.get $len) (i32.const 65536)) (i32.const 1)))))
		(local.get $at))"#
}

fn dealloc() -> &'static str {
	r#"(func (export "dealloc") (param i32 i32))"#
}

fn call(body: &str) -> String {
	format!("(func $call (export \"call\") (param $at i32) (param $len i32) (result i64) {body})")
}

fn binary(functions: &[&str]) -> Vec<u8> {
	wat::parse_str(format!(
		r#"(module
			(import "reifydb" "host_call" (func $host_call (param i32 i32) (result i64)))
			(import "reifydb" "panic" (func $panic (param i32 i32)))
			(memory (export "memory") 1)
			(table $table 1 funcref)
			(global $next (mut i32) (i32.const 1024))
			(global $calls (mut i32) (i32.const 0))
			(data (i32.const 0) "fell over")
			{})"#,
		functions.join("\n")
	))
	.unwrap()
}

fn load(functions: &[&str]) -> GuestModule {
	GuestModule::load(&binary(functions), LIMITS).unwrap()
}

fn guest(body: &str) -> GuestInstance {
	load(&[&abi_tag(), alloc(), dealloc(), &call(body)]).instance(TAG).unwrap()
}

fn unreached(_: &[u8]) -> Result<Vec<u8>, Trap> {
	panic!("the host must not be reached")
}

fn refused(answer: Result<Vec<u8>, Trap>) -> String {
	answer.expect_err("the guest must be refused").to_string()
}

fn unloaded<T>(answer: Result<T, LoadError>) -> String {
	match answer {
		Ok(_) => panic!("the guest must be refused"),
		Err(error) => error.to_string(),
	}
}

#[test]
fn a_reply_of_the_host_reaches_the_guest_through_memory_that_grew() {
	// a slice of guest memory held across `alloc` would write the reply into the memory the guest had before it
	// grew
	let mut guest = guest(RELAY);
	for (sent, answered) in [(0, 0), (5, 3 * PAGE), (3 * PAGE, 1), (8 * PAGE, 8 * PAGE)] {
		let message: Vec<u8> = (0..sent).map(|at| (at % 251) as u8).collect();
		let reply: Vec<u8> = (0..answered).map(|at| (at % 241) as u8).collect();
		let mut seen = Vec::new();
		let answer = guest.call(
			&mut |message| {
				seen.push(message.to_vec());
				Ok(reply.clone())
			},
			&message,
		);
		assert!(answer.unwrap() == reply, "{answered} bytes must come back unchanged");
		assert!(seen == [message], "exactly one call of {sent} bytes must reach the host");
	}
}

#[test]
fn a_message_above_the_cap_is_refused_in_every_direction() {
	let over = 8 * PAGE + 1;
	let cap = format!("exceeds the cap of {} bytes", 8 * PAGE);
	assert!(refused(guest("(i64.const 0)").call(&mut unreached, &vec![0; over])).contains(&cap));
	let mut quiet = guest(&format!("(drop {RELAY}) (i64.const 0)"));
	assert!(refused(quiet.call(&mut |_| Ok(vec![0; over]), &[1])).contains(&cap));
	for len in [over as u32, u32::MAX] {
		let ask = format!("(call $host_call (i32.const 0) (i32.const {}))", len as i32);
		assert!(refused(guest(&ask).call(&mut unreached, &[1])).contains(&cap), "{len}");
		let reply = format!("(i64.const {len})");
		assert!(refused(guest(&reply).call(&mut unreached, &[1])).contains(&cap), "{len}");
	}
}

#[test]
fn a_message_that_leaves_guest_memory_is_refused() {
	for (at, len) in [(PAGE as u32 - 3, 4), (PAGE as u32 + 1, 0), (u32::MAX, 1), (u32::MAX, 100)] {
		let ask = format!("(call $host_call (i32.const {}) (i32.const {len}))", at as i32);
		let said = refused(guest(&ask).call(&mut unreached, &[]));
		assert!(said.contains(&format!("{len} bytes at {at} lies outside")), "{said}");
		let reply = format!("(i64.const {})", ((u64::from(at) << 32) | len) as i64);
		let said = refused(guest(&reply).call(&mut unreached, &[]));
		assert!(said.contains(&format!("{len} bytes at {at} lies outside")), "{said}");
	}
	let mut edge = guest(&format!("(i64.const {})", ((PAGE as u64 - 3) << 32) | 3));
	assert_eq!(edge.call(&mut unreached, &[]).unwrap(), [0; 3], "the last bytes of memory are still readable");
}

#[test]
fn a_buffer_outside_guest_memory_is_never_written() {
	for at in [PAGE as i32 - 3, -1, -4] {
		let alloc = format!("(func (export \"alloc\") (param i32) (result i32) (i32.const {at}))");
		let module = load(&[&abi_tag(), &alloc, dealloc(), &call("(i64.const 0)")]);
		let said = refused(module.instance(TAG).unwrap().call(&mut unreached, &[7; 4]));
		assert!(said.contains(&format!("at {} lies outside", at as u32)), "{said}");
	}
}

#[test]
fn the_host_is_out_of_reach_outside_a_call() {
	// a pointer that outlives the call would let the guest write through a host that is gone
	let poke = "(drop (call $host_call (i32.const 0) (i32.const 1)))";
	let outside = "while no call of the host was running";
	let start =
		load(&[&abi_tag(), alloc(), dealloc(), &call(RELAY), &format!("(func $start {poke}) (start $start)")]);
	assert!(unloaded(start.instance(TAG)).contains(outside));

	let tag = format!("(func (export \"abi_tag\") (result i64) {poke} (i64.const 0))");
	assert!(unloaded(load(&[&tag, alloc(), dealloc(), &call(RELAY)]).instance(TAG)).contains(outside));

	let alloc_pokes = format!("(func (export \"alloc\") (param i32) (result i32) {poke} (i32.const 0))");
	let module = load(&[&abi_tag(), &alloc_pokes, dealloc(), &call(RELAY)]);
	assert!(refused(module.instance(TAG).unwrap().call(&mut unreached, &[1])).contains(outside));

	let dealloc_pokes = format!("(func (export \"dealloc\") (param i32 i32) {poke})");
	let module = load(&[&abi_tag(), alloc(), &dealloc_pokes, &call(RELAY)]);
	let mut calls = 0;
	let answer = module.instance(TAG).unwrap().call(
		&mut |_| {
			calls += 1;
			Ok(Vec::new())
		},
		&[1],
	);
	assert!(refused(answer).contains(outside));
	assert_eq!(calls, 1);
}

#[test]
fn a_guest_that_calls_back_from_inside_alloc_is_refused() {
	// without the refusal the guest holds two references to the host, or recurses until the host stack is gone
	let nested = r#"(func (export "alloc") (param i32) (result i32)
		(global.set $calls (i32.add (global.get $calls) (i32.const 1)))
		(if (i32.gt_u (global.get $calls) (i32.const 1))
			(then (drop (call $host_call (i32.const 0) (i32.const 1)))))
		(i32.const 0))"#;
	let module = load(&[&abi_tag(), nested, dealloc(), &call(RELAY)]);
	let mut calls = 0;
	let answer = module.instance(TAG).unwrap().call(
		&mut |_| {
			calls += 1;
			Ok(vec![1])
		},
		&[1],
	);
	assert!(refused(answer).contains("while no call of the host was running"));
	assert_eq!(calls, 1);
}

#[test]
fn a_refused_back_call_ends_the_call_before_the_guest_can_go_on() {
	let mut guest = guest(&format!("(drop {RELAY}) (drop {RELAY}) (i64.const 0)"));
	let mut calls = 0;
	let answer = guest.call(
		&mut |_| {
			calls += 1;
			Err(Trap::Error(format!("refusal {calls}")))
		},
		&[1],
	);
	assert!(refused(answer).starts_with("refusal 1"));
	assert_eq!(calls, 1);
	assert_eq!(guest.call(&mut |_| Ok(vec![1]), &[1]).unwrap(), [0; 0], "the next call reaches its own host");
}

#[test]
fn a_panic_of_the_host_reaches_the_caller_through_the_guest() {
	let mut guest = guest(RELAY);
	let caught = catch_unwind(AssertUnwindSafe(|| guest.call(&mut |_| panic!("host fell over"), &[1])));
	assert_eq!(caught.unwrap_err().downcast_ref::<&str>(), Some(&"host fell over"));
	assert_eq!(guest.call(&mut |_| Ok(vec![4]), &[1]).unwrap(), [4]);
}

#[test]
fn a_panic_of_the_guest_names_its_message() {
	let panics = |at: i32, len: i32| {
		let body = format!("(call $panic (i32.const {at}) (i32.const {len})) (i64.const 0)");
		refused(guest(&body).call(&mut unreached, &[]))
	};
	assert!(panics(0, 9).starts_with("the guest panicked: fell over"));
	assert!(panics(0, 4).starts_with("the guest panicked: fell\n"));
	assert!(panics(-1, 9).contains("9 bytes at 4294967295 lies outside its memory"));
	assert!(panics(65_530, 9).contains("9 bytes at 65530 lies outside its memory"));
	let trapped = refused(guest("(unreachable)").call(&mut unreached, &[]));
	assert!(trapped.contains("unreachable"), "{trapped}");
}

#[test]
fn a_guest_that_never_ends_uses_up_its_instructions() {
	let endless = refused(guest("(loop $on (br $on)) (i64.const 0)").call(&mut unreached, &[]));
	assert!(endless.starts_with("the guest used up its 1000000 instructions"), "{endless}");
	let filling = "(loop $on (memory.fill (i32.const 0) (i32.const 0) (i32.const 65536)) (br $on)) (i64.const 0)";
	assert!(refused(guest(filling).call(&mut unreached, &[])).contains("used up its 1000000 instructions"));

	let module = load(&[
		"(func (export \"abi_tag\") (result i64) (loop $on (br $on)) (i64.const 0))",
		alloc(),
		dealloc(),
		&call(RELAY),
	]);
	assert!(unloaded(module.instance(TAG)).contains("used up its 1000000 instructions"));
}

#[test]
fn every_call_starts_with_a_full_budget() {
	// each round costs about two thirds of the budget, without a refill the second one ends in a trap
	let busy = r#"(local $left i32)
		(local.set $left (i32.const 130000))
		(loop $on (br_if $on (local.tee $left (i32.sub (local.get $left) (i32.const 1)))))
		(i64.const 0)"#;
	let mut once = guest(busy);
	for _ in 0..3 {
		once.call(&mut unreached, &[]).unwrap();
	}
	assert!(refused(guest(&busy.replace("130000", "260000")).call(&mut unreached, &[])).contains("used up"));
}

#[test]
fn a_guest_cannot_grow_past_its_memory_or_table() {
	let memory = |pages| {
		let mut guest = guest(&format!("(drop (memory.grow (i32.const {pages}))) (i64.const 0)"));
		guest.call(&mut unreached, &[])
	};
	assert_eq!(memory(63).unwrap(), [0; 0]);
	let said = refused(memory(64));
	assert!(said.contains(&(65 * PAGE).to_string()), "{said}");
	let table = |elements| {
		let grow = "(drop (table.grow $table (ref.null func)";
		guest(&format!("{grow} (i32.const {elements}))) (i64.const 0)")).call(&mut unreached, &[])
	};
	assert_eq!(table(65_535).unwrap(), [0; 0]);
	assert!(refused(table(65_536)).contains("65537"));
}

#[test]
fn a_guest_that_recurses_without_end_is_stopped() {
	let said = refused(guest("(call $call (local.get $at) (local.get $len))").call(&mut unreached, &[]));
	assert!(said.contains("call stack exhausted"), "{said}");
}

#[test]
fn a_module_that_imports_anything_but_the_port_is_refused_by_name() {
	let importing = |import: &str| {
		let module = wat::parse_str(format!("(module (import {import}))")).unwrap();
		unloaded(GuestModule::load(&module, LIMITS))
	};
	for (import, name) in [
		(
			"\"wasi_snapshot_preview1\" \"clock_time_get\" (func (param i32 i64 i32) (result i32))",
			"wasi_snapshot_preview1::clock_time_get",
		),
		(
			"\"wasi_snapshot_preview1\" \"random_get\" (func (param i32 i32) (result i32))",
			"wasi_snapshot_preview1::random_get",
		),
		("\"env\" \"memory\" (memory 1)", "env::memory"),
		("\"reifydb\" \"now\" (func (result i64))", "reifydb::now"),
		("\"reifydb\" \"host_call\" (func (param i64) (result i64))", "reifydb::host_call"),
	] {
		let said = importing(import);
		assert!(said.contains(name), "{said}");
	}
}

#[test]
fn a_module_that_runs_different_on_another_machine_is_refused() {
	// shared memory brings waits with a clock, relaxed simd rounds as the cpu does
	for body in [
		"(memory 1 1 shared)",
		"(memory i64 1)",
		"(func (param v128 v128 v128) (result v128)
			(f32x4.relaxed_madd (local.get 0) (local.get 1) (local.get 2)))",
	] {
		let module = wat::parse_str(format!("(module {body})")).unwrap();
		assert!(unloaded(GuestModule::load(&module, LIMITS)).starts_with("compilation failed"), "{body}");
	}
}

#[test]
fn another_abi_tag_is_refused_before_any_other_export_is_touched() {
	let module = load(&["(func (export \"abi_tag\") (result i64) (i64.const 0x2850))"]);
	let refused = module.instance(TAG).err();
	assert_eq!(
		refused,
		Some(LoadError::AbiMismatch {
			guest: 0x2850,
			host: TAG,
		})
	);
	let said = refused.unwrap().to_string();
	assert!(said.contains("0x0000000000002850") && said.contains("0xfedcba9876543210"), "{said}");
}

#[test]
fn a_missing_export_is_named() {
	let (tag, relay) = (abi_tag(), call(RELAY));
	let all = [("abi_tag", tag.as_str()), ("alloc", alloc()), ("dealloc", dealloc()), ("call", relay.as_str())];
	for (missing, _) in all {
		let functions: Vec<_> =
			all.iter().filter(|(name, _)| *name != missing).map(|(_, code)| *code).collect();
		let said = unloaded(load(&functions).instance(TAG));
		assert!(said.contains(&format!("`{missing}`")), "{said}");
	}
	let bare = wat::parse_str(format!("(module {tag})")).unwrap();
	assert!(unloaded(GuestModule::load(&bare, LIMITS).unwrap().instance(TAG)).contains("no memory"));
}

#[test]
fn an_instance_keeps_its_state_and_shares_none() {
	let count = r#"(global.set $calls (i32.add (global.get $calls) (i32.const 1)))
		(i32.store (i32.const 512) (global.get $calls))
		(i64.const 0x20000000004)"#;
	let module = load(&[&abi_tag(), alloc(), dealloc(), &call(count)]);
	let (mut first, mut second) = (module.instance(TAG).unwrap(), module.instance(TAG).unwrap());
	for expected in [1, 2, 3] {
		assert_eq!(first.call(&mut unreached, &[]).unwrap(), [expected, 0, 0, 0]);
	}
	assert_eq!(second.call(&mut unreached, &[]).unwrap(), [1, 0, 0, 0]);
}

#[test]
fn the_guest_gets_back_exactly_the_reply_it_lent() {
	// a reply that is never freed grows the guest on every call, a wrong length breaks its allocator
	let freed = r#"(func (export "dealloc") (param $at i32) (param $len i32)
		(if (i32.or (i32.ne (local.get $at) (i32.const 512)) (i32.ne (local.get $len) (i32.const 4)))
			(then unreachable))
		(global.set $calls (i32.add (global.get $calls) (i32.const 1))))"#;
	let lend = "(i32.store (i32.const 512) (global.get $calls)) (i64.const 0x20000000004)";
	let mut guest = load(&[&abi_tag(), alloc(), freed, &call(lend)]).instance(TAG).unwrap();
	assert_eq!(guest.call(&mut unreached, &[]).unwrap(), [0; 4]);
	assert_eq!(guest.call(&mut unreached, &[]).unwrap(), [1, 0, 0, 0]);
}

#[test]
fn an_instance_moves_between_threads() {
	fn moves<T: Send>(value: T) -> T {
		value
	}
	assert_eq!(moves(guest(RELAY)).call(&mut |_| Ok(vec![9]), &[]).unwrap(), [9]);
}

#[test]
fn only_a_panic_of_the_guest_is_reported_as_a_panic() {
	// A guest cannot fake the kind with its text, and a refusal or a trap of the machine is no panic.
	let trap = |body: &str| guest(body).call(&mut |_| Err(Trap::Error("the guest panicked: no".into())), &[1]);
	assert!(matches!(trap("(call $panic (i32.const 0) (i32.const 9)) (i64.const 0)"), Err(Trap::Panic(_))));
	assert!(matches!(trap("(call $panic (i32.const -1) (i32.const 9)) (i64.const 0)"), Err(Trap::Panic(_))));
	for body in [
		RELAY,
		"(unreachable)",
		"(loop $on (br $on)) (i64.const 0)",
		"(call $call (local.get 0) (local.get 1))",
	] {
		assert!(matches!(trap(body), Err(Trap::Error(_))), "{body}");
	}
}
