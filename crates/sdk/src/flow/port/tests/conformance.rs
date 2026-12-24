// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::Change},
	key::operator::state::{KeyspaceId, group::GroupId},
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
	state::timer::TimerKind,
};
use reifydb_value::{config::ExtensionParams, value::datetime::DateTime};

use crate::{
	error::SdkError,
	flow::{
		operator::timer::Timer,
		port::{
			CallInfo, DiffDictionaries, GuestPort, GuestPortClient, GuestPortEcho, HostPort,
			HostPortClient, HostPortEcho, HostPortReply, OperatorDescriptor, dispatch_host_port,
			guest_port_conformance, host_port_conformance,
			message::{HostTransport, PortError},
			sample::sample,
			shim::loopback::{GuestLoopback, HOST_CALLS_MAX, HostLoopback, over_bytes},
			tests::{encoded, engine_text},
		},
	},
};

#[test]
fn the_host_port_conforms_direct_and_through_bytes() {
	host_port_conformance(HostPortEcho::default());
	let mut echo = HostPortEcho::default();
	host_port_conformance(HostPortClient {
		transport: HostLoopback::new(&mut echo),
	});
}

#[test]
fn the_guest_port_conforms_direct_and_through_bytes() {
	guest_port_conformance(GuestPortEcho::default());
	guest_port_conformance(over_bytes(GuestPortEcho::default()));
}

struct Calling {
	stored: Option<usize>,
}

impl GuestPort for Calling {
	fn describe(&mut self) -> Result<OperatorDescriptor, SdkError> {
		Ok(sample(1))
	}

	fn create(
		&mut self,
		_operator: OperatorId,
		_params: &ExtensionParams,
		_with: &ApplyWith,
	) -> Result<(), SdkError> {
		Err(SdkError::Configuration("refused".to_string()))
	}

	fn bind(&mut self, _input: &RowLayout) -> Result<(), SdkError> {
		Ok(())
	}

	fn apply(
		&mut self,
		host: &mut impl HostPort,
		_info: CallInfo,
		_change: &Change,
		_dictionaries: &[DiffDictionaries],
	) -> Result<(), SdkError> {
		let page = host.state_range(
			GroupId::ROOT,
			KeyspaceId::EMIT,
			Bound::Excluded(&[1]),
			Bound::Unbounded,
			sample(1),
		)?;
		self.stored = Some(page.rows.len());
		Ok(())
	}

	fn on_timer(&mut self, host: &mut impl HostPort, _info: CallInfo, timer: Timer<'_>) -> Result<(), SdkError> {
		host.arm_timer(timer.due, TimerKind::Tick, &sample(1))
	}

	fn sample(&mut self) -> Result<Option<OperatorSample>, SdkError> {
		Ok(None)
	}
}

fn calling() -> GuestPortClient<GuestLoopback<Calling>> {
	over_bytes(Calling {
		stored: None,
	})
}

#[test]
fn a_host_call_from_inside_a_guest_call_reaches_the_host() {
	let mut guest = calling();
	let mut host = Ranged {
		asked: Vec::new(),
	};
	let mut client = HostPortClient {
		transport: &mut host,
	};
	guest.apply(&mut client, sample(0), &sample(0), &[]).unwrap();
	assert_eq!(guest.transport.0.stored, Some(2), "the page of the host must reach the guest");
	assert_eq!(host.asked, [6], "exactly the state_range call must arrive");
}

#[test]
fn an_error_of_the_host_ends_the_guest_call_with_its_text() {
	let mut host = Ranged {
		asked: Vec::new(),
	};
	let mut client = HostPortClient {
		transport: &mut host,
	};
	let timer = Timer {
		due: DateTime::from_nanos(1),
		kind: TimerKind::Seal,
		key: &[],
	};
	let error = calling().on_timer(&mut client, sample(0), timer);
	assert!(engine_text(error).contains("the host only knows ranges"));
	let refused = calling().create(OperatorId(1), &sample(0), &ApplyWith::default());
	assert!(engine_text(refused).contains("refused"));
}

struct Ranged {
	asked: Vec<u8>,
}

impl HostTransport for &mut Ranged {
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		self.asked.push(message[0]);
		match message[0] {
			6 => Ok([vec![0], encoded(&HostPortReply::StateRange(sample(2)))].concat()),
			_ => Err(SdkError::Other("the host only knows ranges".to_string())),
		}
	}
}

#[test]
fn a_loopback_guest_that_never_stops_calling_ends_in_an_error() {
	// without the limit a range that never moves on hangs the test run instead of failing it
	let mut ranged = Ranged {
		asked: Vec::new(),
	};
	let mut port = HostPortClient {
		transport: &mut ranged,
	};
	let mut host = HostPortClient {
		transport: HostLoopback::new(&mut port),
	};
	let mut read =
		|| host.state_range(GroupId::ROOT, KeyspaceId::EMIT, Bound::Unbounded, Bound::Unbounded, sample(1));
	for _ in 0..HOST_CALLS_MAX {
		read().unwrap();
	}
	assert!(engine_text(read()).contains("more than 100000 host calls"));
	assert_eq!(ranged.asked.len(), HOST_CALLS_MAX);
}

#[test]
fn a_malformed_message_never_reaches_the_port() {
	// the echo counts its calls, so one that slipped through shifts every later sample
	let mut port = HostPortEcho::default();
	let refused = dispatch_host_port(&mut port, &[2, 1, 0, 0, 0]);
	assert!(matches!(refused, Err(PortError::Malformed(_))), "{refused:?}");
	host_port_conformance(port);
}
