// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	env,
	fmt::Write,
	panic::{AssertUnwindSafe, catch_unwind},
	process::Command,
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow_async::operator::HostOperator;
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	interface::flow::OperatorCapability, key::operator::state::GroupStateKey, operator_with::ApplyWith,
	state::timer::TimerKind,
};
use reifydb_sdk::{
	error::SdkError,
	flow::port::{
		GuestPort, GuestPortClient, GuestPortEcho, GuestPortReply, HostPort, HostPortClient, HostPortEcho,
		OPERATOR_PORT_ABI_TAG, OperatorDescriptor, dispatch_guest_port, guest_port_conformance,
		host_port_conformance,
		message::{GuestTransport, HostTransport, no_host, reply},
		sample::sample,
	},
};
use reifydb_testing::{
	crash,
	sdk::operator::change::{trigger, trigger_layout},
};
use reifydb_value::config::ExtensionParams;
use reifydb_wasm::module::Trap;
use wat::parse_str;

use super::{WASM_OPERATOR_FUEL, WasmGuest, WasmModule};
use crate::{
	operator::PortOperator,
	tests::{Fixture, OPERATOR, at},
};

const CHILD: &str = "REIFYDB_WASM_SHIM_CHILD";
const RELAY: &str = "(call $host_call (local.get $at) (local.get $len))";
const REPLY: u64 = 512;

fn data(at: u64, bytes: &[u8]) -> String {
	let mut text = format!("(data (i32.const {at}) \"");
	for byte in bytes {
		write!(text, "\\{byte:02x}").unwrap();
	}
	text + "\")"
}

fn piece(at: u64, len: usize) -> String {
	format!("(i64.const {})", (at << 32) | len as u64)
}

fn binary(tag: u64, data: &str, call: &str) -> Vec<u8> {
	parse_str(format!(
		r#"(module
			(import "reifydb" "host_call" (func $host_call (param i32 i32) (result i64)))
			(import "reifydb" "panic" (func $panic (param i32 i32)))
			(memory (export "memory") 1)
			(global $next (mut i32) (i32.const 4096))
			{data}
			(func (export "abi_tag") (result i64) (i64.const {}))
			(func (export "alloc") (param $len i32) (result i32)
				(local $at i32)
				(local.set $at (global.get $next))
				(global.set $next (i32.add (local.get $at) (local.get $len)))
				(block $fits
					(br_if $fits (i32.le_u (global.get $next) (i32.mul (memory.size) (i32.const 65536))))
					(drop (memory.grow (i32.add (i32.div_u (local.get $len) (i32.const 65536)) (i32.const 1)))))
				(local.get $at))
			(func (export "dealloc") (param i32 i32))
			(func (export "call") (param $at i32) (param $len i32) (result i64) {call}))"#,
		tag as i64
	))
	.unwrap()
}

fn guest(data: &str, call: &str) -> WasmGuest {
	let module = WasmModule::load(&binary(OPERATOR_PORT_ABI_TAG, data, call)).unwrap();
	module.guest().unwrap().transport
}

struct ThroughGuest {
	guest: WasmGuest,
	host: HostPortEcho,
}

impl HostTransport for ThroughGuest {
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		self.guest.call(&mut self.host, message)
	}
}

struct Relayed {
	guest: WasmGuest,
	echo: GuestPortEcho,
}

impl GuestTransport for Relayed {
	fn call(&mut self, _back: &mut impl HostPort, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		let mut answer = |message: &[u8]| {
			dispatch_guest_port(&mut self.echo, &mut no_host(), message)
				.map_err(|error| Trap::Error(error.to_string()))
		};
		self.guest.0.call(&mut answer, message).map_err(|trap| SdkError::Other(trap.to_string()))
	}
}

#[test]
fn both_ports_conform_through_guest_memory() {
	host_port_conformance(HostPortClient {
		transport: ThroughGuest {
			guest: guest("", RELAY),
			host: HostPortEcho::default(),
		},
	});
	guest_port_conformance(GuestPortClient {
		transport: Relayed {
			guest: guest("", RELAY),
			echo: GuestPortEcho::default(),
		},
	});
}

fn state_get() -> Vec<u8> {
	struct Kept(Vec<u8>);

	impl HostTransport for &mut Kept {
		fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
			self.0 = message.to_vec();
			Err(SdkError::Other("no".to_string()))
		}
	}

	let mut kept = Kept(Vec::new());
	let keys: Vec<GroupStateKey> = sample(1);
	HostPortClient {
		transport: &mut kept,
	}
	.state_get(&keys)
	.unwrap_err();
	kept.0
}

#[test]
fn a_malformed_back_call_fails_the_call_even_if_the_guest_answers_ok() {
	// the host port never sees such a message, so nothing but the transport can remember the failure
	let message = state_get();
	let cut = message.split_last().unwrap().1.to_vec();
	let trailing = [message.as_slice(), &[0]].concat();
	let forged = [&message[..1], &[0xff; 4]].concat();
	let answers_ok = |sent: &[u8]| {
		let data = data(0, sent) + &data(REPLY, &[0, 5, 0]);
		let call = format!(
			"(drop (call $host_call (i32.const 0) (i32.const {}))) {}",
			sent.len(),
			piece(REPLY, 3)
		);
		GuestPortClient {
			transport: guest(&data, &call),
		}
		.sample()
	};
	assert_eq!(count(&message), 1, "the untouched message must reach the host");
	for (sent, reason) in [
		(Vec::new(), "malformed port message"),
		(vec![250], "unknown HostPort tag 250"),
		(cut, "malformed port message"),
		(trailing, "trailing bytes: 1 remaining"),
		(forged, "count 4294967295"),
	] {
		let said = answers_ok(&sent).expect_err("the call must fail").to_string();
		assert!(said.contains(reason), "{sent:?}: {said}");
		assert_eq!(count(&sent), 0, "{sent:?} must never reach the host");
	}
}

fn count(sent: &[u8]) -> usize {
	let mut host = Counting(0);
	let call = format!("(call $host_call (i32.const 0) (i32.const {}))", sent.len());
	drop(guest(&data(0, sent), &call).call(
		&mut HostPortClient {
			transport: &mut host,
		},
		&[],
	));
	host.0
}

struct Counting(usize);

impl HostTransport for &mut Counting {
	fn call(&mut self, _message: &[u8]) -> Result<Vec<u8>, SdkError> {
		self.0 += 1;
		Err(SdkError::Other("no".to_string()))
	}
}

#[test]
fn a_malformed_answer_of_the_guest_is_an_error() {
	let answered = |answer: &[u8]| {
		GuestPortClient {
			transport: guest(&data(REPLY, answer), &piece(REPLY, answer.len())),
		}
		.sample()
	};
	assert_eq!(answered(&[0, 5, 0]).unwrap(), None);
	for (answer, reason) in [
		(&[][..], "malformed port message"),
		(&[0], "malformed port message"),
		(&[0, 5], "malformed port message"),
		(&[0, 5, 0, 0], "trailing bytes: 1 remaining"),
		(&[0, 4], "GuestPort::sample was asked"),
		(&[0, 77], "unknown GuestPort tag 77"),
		(&[1, 2, 0], "method 5 was asked and method 2 answered"),
		(&[9], "unknown status 9"),
	] {
		let said = answered(answer).expect_err("the answer must be refused").to_string();
		assert!(said.contains(reason), "{answer:?}: {said}");
	}
}

#[test]
fn a_guest_asked_outside_apply_and_on_timer_gets_an_error_from_the_host() {
	let mut guest = GuestPortClient {
		transport: guest(
			&data(0, &state_get()),
			&format!("(call $host_call (i32.const 0) (i32.const {}))", state_get().len()),
		),
	};
	let answer = guest.transport.call(&mut no_host(), &[]).unwrap();
	assert_eq!(answer[0], 1, "the host must answer an error");
	assert!(String::from_utf8_lossy(&answer).contains("no host call outside apply and on_timer"));
	assert!(guest.describe().is_err());
}

#[test]
fn a_panic_of_the_host_unwinds_through_the_guest() {
	struct Falling;

	impl HostTransport for Falling {
		fn call(&mut self, _message: &[u8]) -> Result<Vec<u8>, SdkError> {
			panic!("host fell over")
		}
	}

	let mut guest = guest("", RELAY);
	let mut host = HostPortClient {
		transport: Falling,
	};
	let message = state_get();
	let caught = catch_unwind(AssertUnwindSafe(|| guest.call(&mut host, &message)));
	assert_eq!(caught.unwrap_err().downcast_ref::<&str>(), Some(&"host fell over"));
}

#[test]
fn a_panic_of_the_guest_unwinds_and_a_refusal_of_the_host_stays_an_error() {
	// The report names the kind after how the call ended, so a panic must not come back as an error.
	let message = data(0, b"guest fell over");
	let mut panics = guest(&message, "(call $panic (i32.const 0) (i32.const 15)) (i64.const 0)");
	let caught = catch_unwind(AssertUnwindSafe(|| panics.call(&mut no_host(), &[])));
	let payload = caught.expect_err("the panic must reach the caller");
	let said = payload.downcast_ref::<String>().expect("the panic must carry its text");
	assert!(said.starts_with("the guest panicked: guest fell over"), "{said}");

	let malformed = "(call $host_call (i32.const 0) (i32.const 0))";
	let refused = guest("", malformed).call(&mut no_host(), &[]).expect_err("the refusal must fail the call");
	assert!(refused.to_string().contains("malformed port message"), "{refused}");
	assert!(guest("", "(unreachable)").call(&mut no_host(), &[]).is_err());
}

#[test]
fn a_guest_of_another_abi_is_refused_with_both_tags() {
	let module = WasmModule::load(&binary(7, "", RELAY)).unwrap();
	let said = module.guest().err().expect("the tag must be checked").to_string();
	assert!(said.contains("0x0000000000000007"), "{said}");
	assert!(said.contains(&format!("{OPERATOR_PORT_ABI_TAG:#018x}")), "{said}");
}

fn failing_operator() -> PortOperator<GuestPortClient<WasmGuest>> {
	let descriptor = OperatorDescriptor {
		input: Vec::new(),
		output: Vec::new(),
		capabilities: OperatorCapability::STANDARD.to_vec(),
		..sample(0)
	};
	let descriptor = reply(0, Ok(GuestPortReply::Describe(descriptor))).unwrap();
	let data = [data(0, b"guest fell over"), data(REPLY, &descriptor), data(256, &[0, 1, 0, 2])].concat();
	let call = format!(
		r#"(block $sample (block $on_timer (block $apply (block $bind (block $create (block $describe
			(br_table $describe $create $bind $apply $on_timer $sample (i32.load8_u (local.get $at))))
			(return {}))
			(return {}))
			(return {}))
			(loop $on (memory.fill (i32.const 0) (i32.const 0) (i32.const 65536)) (br $on)))
			(call $panic (i32.const 0) (i32.const 15)))
			(unreachable)"#,
		piece(REPLY, descriptor.len()),
		piece(256, 2),
		piece(258, 2),
	);
	let module = WasmModule::load(&binary(OPERATOR_PORT_ABI_TAG, &data, &call)).unwrap();
	let params = ExtensionParams::new("params", Default::default());
	let mut operator =
		PortOperator::create(module.guest().unwrap(), OPERATOR, &params, &ApplyWith::default()).unwrap();
	operator.bind_layouts(Some(trigger_layout().unwrap()), None).unwrap();
	operator
}

mod slow_tests {
	use super::*;

	#[test]
	fn a_trap_in_any_stage_stops_the_process_and_says_why() {
		// a trap that comes back as an ordinary error lets the flow run on with a guest that stopped halfway
		let fuel = format!("the guest used up its {WASM_OPERATOR_FUEL} instructions");
		let stages = [
			("apply", fuel.as_str()),
			("on_timer", "the guest panicked: guest fell over"),
			("sample", "wasm `unreachable` instruction executed"),
		];
		if let Ok(stage) = env::var(CHILD) {
			let mut operator = failing_operator();
			let mut fixture = Fixture::new();
			let timer = Timer {
				due: at(70),
				kind: TimerKind::Tick,
				key: EncodedKey::new([]),
			};
			match stage.as_str() {
				"apply" => drop(operator.apply(&mut fixture.host(), trigger())),
				"on_timer" => drop(operator.on_timer(&mut fixture.host(), timer)),
				_ => drop(operator.sample()),
			}
			println!("the call returned");
			return;
		}
		for (stage, reason) in stages {
			let output = crash::run_child(
				Command::new(env::current_exe().unwrap())
					.args([
						"--exact",
						"shim::wasm::tests::slow_tests::a_trap_in_any_stage_stops_the_process_and_says_why",
						"--nocapture",
					])
					.env(CHILD, stage),
			);
			let said = String::from_utf8_lossy(&output.stderr);
			assert!(!output.status.success(), "{stage} must stop the process: {said}");
			assert!(!String::from_utf8_lossy(&output.stdout).contains("the call returned"), "{stage}");
			assert!(said.contains(reason), "{stage} must say {reason}: {said}");
			for (key, value) in [("operator:", "7"), ("stage:", stage)] {
				let reported = said
					.lines()
					.any(|line| line.strip_prefix(key).is_some_and(|rest| rest.trim() == value));
				assert!(reported, "{stage} must report {key} {value}: {said}");
			}
		}
	}
}
