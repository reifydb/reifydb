// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::hint::black_box;

use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::Diff},
	operator_with::ApplyWith,
};
use reifydb_value::{
	config::ExtensionParams,
	error::{
		Diagnostic,
		render::{DefaultRenderer, DiagnosticRenderer},
	},
};

use crate::{
	error::SdkError,
	flow::port::{
		GuestPort, GuestPortCall, GuestPortClient, GuestPortEcho, GuestPortReply, HostPort, HostPortCall,
		HostPortClient, HostPortEcho, HostPortReply,
		codec::PortDecode,
		dispatch_guest_port, dispatch_host_port, guest_port_conformance, host_port_conformance,
		message::{GuestTransport, HostTransport, decode_all},
		sample::sample,
		tests::{allocation::peak_bytes, encoded, message::diagnostic},
	},
};

const CREATE: u8 = 1;
const SEEDS: u64 = 1_000;
const BYTES_PER_BYTE: usize = 128;
const BYTES_FIXED: usize = 64 * 1024;

struct Recorded<'log, P> {
	port: P,
	calls: &'log mut Vec<Vec<u8>>,
	replies: &'log mut Vec<Vec<u8>>,
}

impl<P: HostPort> HostTransport for Recorded<'_, P> {
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		let reply = dispatch_host_port(&mut self.port, message)?;
		self.calls.push(message.to_vec());
		self.replies.push(reply.clone());
		Ok(reply)
	}
}

impl<P: GuestPort> GuestTransport for Recorded<'_, P> {
	fn call(&mut self, back: &mut impl HostPort, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		let reply = dispatch_guest_port(&mut self.port, back, message)?;
		self.calls.push(message.to_vec());
		self.replies.push(reply.clone());
		Ok(reply)
	}
}

fn host_messages() -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
	let (mut calls, mut replies) = (Vec::new(), Vec::new());
	host_port_conformance(HostPortClient {
		transport: Recorded {
			port: HostPortEcho::default(),
			calls: &mut calls,
			replies: &mut replies,
		},
	});
	(calls, replies)
}

fn guest_messages() -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
	// the options of apply encode in map order, so a create call must hold at most one to keep a seed repeatable
	let (mut calls, mut replies) = (Vec::new(), Vec::new());
	guest_port_conformance(GuestPortClient {
		transport: Recorded {
			port: GuestPortEcho::default(),
			calls: &mut calls,
			replies: &mut replies,
		},
	});
	calls.retain(|call| call[0] != CREATE);
	let options = (sample::<ExtensionParams>(1), ApplyWith::default());
	calls.push([vec![CREATE], encoded(&(OperatorId(1), options))].concat());
	(calls, replies)
}

struct Random(u64);

impl Random {
	fn next(&mut self) -> u64 {
		self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
		let mixed = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
		let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
		mixed ^ (mixed >> 31)
	}

	fn below(&mut self, limit: usize) -> usize {
		(self.next() % limit.max(1) as u64) as usize
	}
}

fn mutate(message: &mut Vec<u8>, random: &mut Random) {
	let at = random.below(message.len());
	match random.below(7) {
		0 if !message.is_empty() => message[at] ^= 1 << random.below(8),
		1 if !message.is_empty() => message[at] = random.next() as u8,
		2 => message.truncate(at),
		3 => message.insert(at, random.next() as u8),
		4 => {
			let end = (at + random.below(16)).min(message.len());
			message.drain(at..end);
		}
		5 => {
			let from = random.below(message.len());
			let end = (from + random.below(32)).min(message.len());
			let copied = message[from..end].to_vec();
			message.splice(at..at, copied);
		}
		_ if message.len() >= at + 4 => {
			let counts = [u32::MAX, 0x7fff_ffff, 0x0001_0000, 257, 0];
			let count = counts[random.below(counts.len())];
			message[at..at + 4].copy_from_slice(&count.to_le_bytes());
		}
		_ => message.push(0xff),
	}
}

fn read_rows(rows: &[Row]) {
	for row in rows {
		for (position, base) in (0..=u8::MAX).zip(row.bases()) {
			for index in 0..base.shape().field_count() {
				let index = u16::try_from(index).unwrap();
				black_box(row.value(RowSlot::Base {
					base: position,
					index,
				}));
			}
		}
	}
}

fn read_diff(diff: &Diff) {
	match diff {
		Diff::Insert {
			post,
			..
		} => read_rows(post),
		Diff::Update {
			pre,
			post,
			..
		} => {
			read_rows(pre);
			read_rows(post);
		}
		Diff::Remove {
			pre,
			..
		} => read_rows(pre),
	}
}

trait Mutated {
	type Decoded<'wire>: PortDecode<'wire>;

	fn read(decoded: Self::Decoded<'_>);
}

fn survive<M: Mutated>(messages: &[Vec<u8>]) {
	let mut accepted = 0;
	for seed in 0..SEEDS {
		let mut random = Random(seed);
		for (position, message) in messages.iter().enumerate() {
			let mut mutated = message.clone();
			for _ in 0..1 + random.below(3) {
				mutate(&mut mutated, &mut random);
			}
			let (decoded, peak) = peak_bytes(|| decode_all::<M::Decoded<'_>>(&mutated));
			let limit = mutated.len() * BYTES_PER_BYTE + BYTES_FIXED;
			assert!(
				peak <= limit,
				"message {position} with seed {seed}: {} bytes made the decoder hold {peak}",
				mutated.len()
			);
			if let Ok(value) = decoded {
				accepted += 1;
				M::read(value);
			}
		}
	}
	assert!(accepted > 0, "no mutated message decoded, so no decoded value was read");
}

struct HostCalls;

impl Mutated for HostCalls {
	type Decoded<'wire> = HostPortCall<'wire>;

	fn read(decoded: Self::Decoded<'_>) {
		if let HostPortCall::Emit {
			diff,
		} = decoded
		{
			read_diff(&diff.diff);
		}
	}
}

struct GuestCalls;

impl Mutated for GuestCalls {
	type Decoded<'wire> = GuestPortCall<'wire>;

	fn read(decoded: Self::Decoded<'_>) {
		if let GuestPortCall::Apply {
			change,
			..
		} = decoded
		{
			change.diffs.iter().for_each(read_diff);
		}
	}
}

struct HostReplies;

impl Mutated for HostReplies {
	type Decoded<'wire> = HostPortReply;

	fn read(decoded: Self::Decoded<'_>) {
		black_box(decoded);
	}
}

struct GuestReplies;

impl Mutated for GuestReplies {
	type Decoded<'wire> = GuestPortReply;

	fn read(decoded: Self::Decoded<'_>) {
		black_box(decoded);
	}
}

struct Errors;

impl Mutated for Errors {
	type Decoded<'wire> = Diagnostic;

	fn read(decoded: Self::Decoded<'_>) {
		black_box(DefaultRenderer.render(&decoded));
	}
}

#[test]
fn no_mutated_host_call_panics_or_allocates_past_its_size() {
	survive::<HostCalls>(&host_messages().0);
}

#[test]
fn no_mutated_guest_call_panics_or_allocates_past_its_size() {
	survive::<GuestCalls>(&guest_messages().0);
}

#[test]
fn no_mutated_reply_panics_or_allocates_past_its_size() {
	let after_status = |replies: Vec<Vec<u8>>| -> Vec<Vec<u8>> {
		replies.into_iter().map(|reply| reply[1..].to_vec()).collect()
	};
	survive::<HostReplies>(&after_status(host_messages().1));
	survive::<GuestReplies>(&after_status(guest_messages().1));
}

#[test]
fn no_mutated_error_panics_when_it_is_decoded_or_shown() {
	survive::<Errors>(&vec![encoded(&diagnostic()); 100]);
}
