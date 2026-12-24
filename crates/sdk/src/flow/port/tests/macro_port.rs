// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_macro::operator_port;

use crate::{
	error::SdkError,
	flow::{
		operator::timer::Timer,
		port::message::{HostTransport, PortError},
	},
};

struct Loopback<F>(F);

impl<F> HostTransport for Loopback<F>
where
	F: FnMut(&[u8]) -> Result<Vec<u8>, PortError>,
{
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		Ok((self.0)(message)?)
	}
}

#[operator_port]
pub trait EveryPassingPort {
	fn lent(&mut self, rows: &[EncodedPodRow], one: &EncodedPodRow) -> Result<Vec<EncodedPodRow>, SdkError>;

	fn raw(&mut self, bytes: &[u8], text: &str, timer: Timer<'_>) -> Result<String, SdkError>;

	fn moved(&mut self, rows: Vec<(u64, EncodedPodRow)>, limit: usize) -> Result<Option<u64>, SdkError>;

	fn r#type(&mut self, message: u64, reply: u64, port: u64, back: u64, w: u64) -> Result<(), SdkError>;
}

#[test]
fn a_port_with_every_kind_of_argument_round_trips() {
	every_passing_port_conformance(EveryPassingPortEcho::default());
	let mut echo = EveryPassingPortEcho::default();
	every_passing_port_conformance(EveryPassingPortClient {
		transport: Loopback(|message: &[u8]| dispatch_every_passing_port(&mut echo, message)),
	});
}

struct Addresses(Vec<*const u8>);

impl EveryPassingPort for Addresses {
	fn lent(&mut self, rows: &[EncodedPodRow], one: &EncodedPodRow) -> Result<Vec<EncodedPodRow>, SdkError> {
		self.0.extend(rows.iter().chain([one]).map(|row| row.as_slice().as_ptr()));
		Ok(Vec::new())
	}

	fn raw(&mut self, bytes: &[u8], text: &str, _timer: Timer<'_>) -> Result<String, SdkError> {
		self.0.extend([bytes.as_ptr(), text.as_ptr()]);
		Ok(String::new())
	}

	fn moved(&mut self, rows: Vec<(u64, EncodedPodRow)>, _limit: usize) -> Result<Option<u64>, SdkError> {
		self.0.extend(rows.iter().map(|(_, row)| row.as_slice().as_ptr()));
		Ok(None)
	}

	fn r#type(&mut self, _: u64, _: u64, _: u64, _: u64, _: u64) -> Result<(), SdkError> {
		Ok(())
	}
}

#[test]
fn a_direct_call_hands_over_the_same_bytes() {
	// a port that encoded or cloned on the way would show another address
	fn drive(port: &mut impl EveryPassingPort, rows: Vec<EncodedPodRow>, raw: &[u8], text: &str, timer: Timer<'_>) {
		port.lent(&rows, &rows[0]).unwrap();
		port.raw(raw, text, timer).unwrap();
		port.moved(rows.into_iter().map(|row| (1, row)).collect(), 1).unwrap();
	}

	let rows = vec![EncodedPodRow::new(&[1; 64]), EncodedPodRow::new(&[2; 64])];
	let at: Vec<_> = rows.iter().map(|row| row.as_slice().as_ptr()).collect();
	let (raw, text) = ([3u8; 4], "text");
	let mut seen = Addresses(Vec::new());
	drive(&mut seen, rows, &raw, text, crate::flow::port::sample::sample(0));
	assert_eq!(seen.0, [at[0], at[1], at[0], raw.as_ptr(), text.as_ptr(), at[0], at[1]]);
}

#[test]
fn dispatch_lends_raw_bytes_out_of_the_message() {
	let mut message = vec![1];
	message.extend([2, 0, 0, 0, 8, 9]);
	message.extend([1, 0, 0, 0, b'x']);
	message.extend([0; 13]);
	let mut seen = Addresses(Vec::new());
	dispatch_every_passing_port(&mut seen, &message).unwrap();
	assert_eq!(seen.0, [message[5..].as_ptr(), message[11..].as_ptr()]);
}

macro_rules! hash_of {
	($port:ident) => {{
		let mut echo = $port::PortEcho::default();
		$port::port_conformance($port::PortClient {
			transport: Loopback(|message: &[u8]| $port::dispatch_port(&mut echo, message)),
		});
		$port::PORT_HASH
	}};
}

mod base {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	pub trait Port {
		fn a(&mut self, x: u64) -> Result<(), SdkError>;
		fn b(&mut self) -> Result<u64, SdkError>;
	}
}

mod renamed_argument {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	pub trait Port {
		fn a(&mut self, y: u64) -> Result<(), SdkError>;
		fn b(&mut self) -> Result<u64, SdkError>;
	}
}

mod swapped {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	pub trait Port {
		fn b(&mut self) -> Result<u64, SdkError>;
		fn a(&mut self, x: u64) -> Result<(), SdkError>;
	}
}

mod added {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	pub trait Port {
		fn a(&mut self, x: u64) -> Result<(), SdkError>;
		fn b(&mut self) -> Result<u64, SdkError>;
		fn c(&mut self) -> Result<(), SdkError>;
	}
}

mod removed {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	pub trait Port {
		fn a(&mut self, x: u64) -> Result<(), SdkError>;
	}
}

mod renamed_method {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	pub trait Port {
		fn a(&mut self, x: u64) -> Result<(), SdkError>;
		fn c(&mut self) -> Result<u64, SdkError>;
	}
}

mod argument_type {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	pub trait Port {
		fn a(&mut self, x: &[u64]) -> Result<(), SdkError>;
		fn b(&mut self) -> Result<u64, SdkError>;
	}
}

mod reply_type {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	pub trait Port {
		fn a(&mut self, x: u64) -> Result<(), SdkError>;
		fn b(&mut self) -> Result<Option<u64>, SdkError>;
	}
}

mod moved_argument {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	pub trait Port {
		fn a(&mut self) -> Result<(), SdkError>;
		fn b(&mut self, x: u64) -> Result<u64, SdkError>;
	}
}

mod small_page {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	#[derive(Debug, PartialEq)]
	pub struct Page {
		pub rows: u64,
	}

	#[operator_port]
	pub trait Port {
		fn page(&mut self) -> Result<Page, SdkError>;
	}
}

mod grown_page {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	#[derive(Debug, PartialEq)]
	pub struct Page {
		pub rows: u64,
		pub more: bool,
	}

	#[operator_port]
	pub trait Port {
		fn page(&mut self) -> Result<Page, SdkError>;
	}
}

mod renamed_field {
	use reifydb_macro::operator_port;

	use crate::error::SdkError;

	#[operator_port]
	#[derive(Debug, PartialEq)]
	pub struct Page {
		pub lines: u64,
	}

	#[operator_port]
	pub trait Port {
		fn page(&mut self) -> Result<Page, SdkError>;
	}
}

#[test]
fn every_change_to_the_wire_changes_the_hash() {
	let hashes = [
		("base", hash_of!(base)),
		("swapped", hash_of!(swapped)),
		("added", hash_of!(added)),
		("removed", hash_of!(removed)),
		("renamed method", hash_of!(renamed_method)),
		("argument type", hash_of!(argument_type)),
		("reply type", hash_of!(reply_type)),
		("moved argument", hash_of!(moved_argument)),
		("small page", hash_of!(small_page)),
		("grown page", hash_of!(grown_page)),
		("renamed field", hash_of!(renamed_field)),
	];
	for (position, (left, left_hash)) in hashes.iter().enumerate() {
		for (right, right_hash) in &hashes[..position] {
			assert_ne!(left_hash, right_hash, "{left} and {right} would pass as the same port");
		}
	}
}

#[test]
fn renaming_an_argument_keeps_the_hash() {
	assert_eq!(hash_of!(base), hash_of!(renamed_argument), "the bytes are the same, so old guests must load");
}
