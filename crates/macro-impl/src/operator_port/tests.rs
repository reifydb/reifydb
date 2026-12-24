// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::TokenStream;

use super::operator_port;

fn expand(source: &str) -> String {
	let tokens = operator_port(TokenStream::new(), source.parse().unwrap()).to_string();
	tokens.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn port_with(method: &str) -> String {
	expand(&format!("pub trait Port {{ {method} }}"))
}

fn assert_refused(source: &str, reason: &str) {
	let out = expand(source);
	assert!(out.contains("compile_error"), "{source} was accepted: {out}");
	assert!(out.contains(reason), "{source} was refused for another reason: {out}");
}

fn assert_method_refused(method: &str, reason: &str) {
	assert_refused(&format!("pub trait Port {{ {method} }}"), reason);
}

#[test]
fn tags_follow_the_method_position() {
	let out = expand(
		"pub trait HostPort { fn zebra(&mut self) -> Result<(), SdkError>; fn state_get(&mut self) -> Result<(), SdkError>; }",
	);
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("pub enum HostPortCall { Zebra { } , StateGet { } }"), "{out}");
	assert!(out.contains("pub enum HostPortReply { Zebra (()) , StateGet (()) }"), "{out}");
	assert!(out.contains("0u8 => Self :: Zebra { }"), "{out}");
	assert!(out.contains("1u8 => Self :: StateGet { }"), "{out}");
}

#[test]
fn the_call_enum_owns_what_the_wire_cannot_lend() {
	let out = port_with(
		"fn call(&mut self, list: &[Key], one: &Change, raw: &[u8], text: &str, bound: Bound<&[u8]>, timer: Timer<'_>, moved: Vec<Key>) -> Result<(), SdkError>;",
	);
	for field in [
		"list : :: std :: vec :: Vec < Key >",
		"one : Change",
		"raw : & 'wire [u8]",
		"text : & 'wire str",
		"bound : Bound < & 'wire [u8] >",
		"timer : Timer < 'wire >",
		"moved : Vec < Key >",
	] {
		assert!(out.contains(field), "{field} is missing in {out}");
	}
	assert!(out.contains("pub enum PortCall < 'wire >"), "{out}");
	assert!(
		out.contains("__port . call (& list , & one , raw , text , bound , timer , moved)"),
		"dispatch must lend exactly what the trait borrows: {out}"
	);
}

#[test]
fn a_port_without_borrowed_data_has_no_lifetime() {
	let out = port_with("fn call(&mut self, keys: &[Key]) -> Result<(), SdkError>;");
	assert!(out.contains("pub enum PortCall { Call"), "{out}");
}

#[test]
fn the_back_channel_is_passed_and_never_encoded() {
	let out = port_with(
		"fn apply(&mut self, host: &mut impl HostPort, change: &Change) -> Result<(), SdkError>; fn sample(&mut self) -> Result<(), SdkError>;",
	);
	assert!(out.contains("Apply { change : Change }"), "the host must not be a wire field: {out}");
	assert!(out.contains("__port . apply (__back , & change)"), "{out}");
	assert!(out.contains("self . transport . call (host , & __message)"), "{out}");
	assert!(out.contains("no_host () , & __message)"), "a call without a host must get the refusing one: {out}");
}

#[test]
fn a_method_that_the_wire_cannot_carry_is_refused() {
	assert_method_refused("fn a<T>(&mut self, x: T) -> Result<(), SdkError>;", "cannot be generic");
	assert_method_refused("fn a(&mut self) -> Result<(), SdkError> { Ok(()) }", "default body");
	assert_method_refused("fn a(&self) -> Result<(), SdkError>;", "takes &mut self");
	assert_method_refused("fn a(self) -> Result<(), SdkError>;", "takes &mut self");
	assert_method_refused("fn a(x: u64) -> Result<(), SdkError>;", "takes &mut self");
	assert_method_refused("fn a(&mut self) -> u64;", "must return Result");
	assert_method_refused("fn a(&mut self);", "must return Result");
	assert_method_refused("fn a(&mut self) -> Result<u64>;", "must return Result");
	assert_method_refused("fn a(&mut self) -> Result<&[u8], SdkError>;", "reply cannot borrow");
	assert_method_refused("fn a(&mut self) -> Result<Option<Timer<'_>>, SdkError>;", "reply cannot borrow");
	assert_method_refused("fn a(&mut self, x: &mut u64) -> Result<(), SdkError>;", "borrowed mutably");
	assert_method_refused("fn a(&mut self, x: Option<&mut u64>) -> Result<(), SdkError>;", "borrowed mutably");
	assert_method_refused("fn a(&mut self, (x, y): (u64, u64)) -> Result<(), SdkError>;", "plain name");
	assert_method_refused("fn a(&mut self, x: [u8; 4]) -> Result<(), SdkError>;", "unsupported port type");
	assert_method_refused("fn a(&mut self, x: impl Iterator) -> Result<(), SdkError>;", "unsupported port type");
}

#[test]
fn a_second_or_late_port_argument_is_refused() {
	let reason = "at most one port argument and it comes first";
	assert_method_refused("fn a(&mut self, x: u64, host: &mut impl HostPort) -> Result<(), SdkError>;", reason);
	assert_method_refused(
		"fn a(&mut self, host: &mut impl HostPort, other: &mut impl HostPort) -> Result<(), SdkError>;",
		reason,
	);
}

#[test]
fn an_item_that_is_no_port_is_refused() {
	assert_refused("pub enum Port { A }", "expects a trait or a struct");
	assert_refused("pub fn port() {}", "expects a trait or a struct");
	assert_refused("pub trait Port {}", "at least one method");
	assert_refused("pub trait Port<T> { fn a(&mut self) -> Result<(), SdkError>; }", "cannot be generic");
	assert_refused("pub trait Port { type A; }", "holds only methods");
	assert_refused("pub struct Pair(u64, u64);", "named fields");
	assert_refused("pub struct Page<T> { rows: T }", "cannot be generic");
	let out = operator_port("tag = 3".parse().unwrap(), "pub trait Port {}".parse().unwrap()).to_string();
	assert!(out.contains("accepts no argument"), "{out}");
}

#[test]
fn a_port_stops_at_what_one_tag_byte_can_name() {
	let methods = |count: usize| -> String {
		(0..count).map(|index| format!("fn m{index}(&mut self) -> Result<(), SdkError>;")).collect()
	};
	let full = port_with(&methods(256));
	assert!(!full.contains("compile_error"), "256 methods fit one byte");
	assert!(full.contains("255u8 => Self :: M255"), "the last method must keep its own tag");
	assert_method_refused(&methods(257), "at most 256 methods");
}

#[test]
fn a_struct_is_read_in_the_order_it_is_written() {
	let out = expand("pub struct RangePage { pub rows: Vec<Key>, pub resume: Option<Key> }");
	assert!(!out.contains("compile_error"), "{out}");
	let position = |text: &str| out.find(text).unwrap_or_else(|| panic!("{text} is missing in {out}"));
	assert!(position("encode (& self . rows") < position("encode (& self . resume"), "{out}");
	assert!(position("rows : :: reifydb_sdk") < position("resume : :: reifydb_sdk"), "{out}");
	assert!(position("fnv (\"rows\")") < position("fnv (\"resume\")"), "{out}");
}
