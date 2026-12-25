// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{frame::Frame, wire::WireFormat as ClientWireFormat};
use reifydb_engine::ephemeral_subscription::HydrateError;
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::{
	context::{
		clock::{Clock, MockClock},
		rng::Rng,
	},
	sync::mutex::Mutex,
};
use reifydb_subscription::delivery::DeliveryResult;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows, uuid::Uuid7},
};

use super::EphemeralSubscribeError;
use crate::{
	errors::CreateEphemeralSubscriptionError,
	handler::remote::end_remote_proxy,
	registry::EphemeralSubscriptionRegistry,
	wire_sink::{ChangeDelivery, EphemeralSubscribedEntry, WireSink},
};

const ENDED: EphemeralSubscriptionId = EphemeralSubscriptionId(1);
const OTHER: EphemeralSubscriptionId = EphemeralSubscriptionId(2);

fn error_with_code(code: &str) -> ValueError {
	ValueError(Box::new(Diagnostic {
		code: code.to_string(),
		message: "remote stream ended".to_string(),
		..Default::default()
	}))
}

type Closed = (EphemeralSubscriptionId, Option<String>);

#[derive(Clone, Default)]
struct ClosedSink(Arc<Mutex<Vec<Closed>>>);

impl WireSink for ClosedSink {
	type Format = ();

	fn client_wire_format(_format: ()) -> ClientWireFormat {
		ClientWireFormat::Rbcf
	}

	fn send_ephemeral_subscribed(&self, _ephemeral_subscriptions: &[EphemeralSubscribedEntry]) -> DeliveryResult {
		DeliveryResult::Delivered
	}

	fn send_change(&self, _format: (), _entries: Vec<(EphemeralSubscriptionId, Vec<Frame>)>) -> ChangeDelivery {
		ChangeDelivery::Delivered {
			failed: Vec::new(),
		}
	}

	fn send_ephemeral_subscription_closed(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		reason: Option<Diagnostic>,
	) -> DeliveryResult {
		self.0.lock().push((ephemeral_subscription_id, reason.map(|reason| reason.code)));
		DeliveryResult::Delivered
	}
}

fn end_with(result: Result<(), ValueError>) -> Vec<Closed> {
	// Both subscriptions share one connection, so closing by connection instead of by id would show up here.
	let clock = Clock::Mock(MockClock::from_millis(1000));
	let registry = EphemeralSubscriptionRegistry::new(clock.clone());
	let sink = ClosedSink::default();
	let connection = Uuid7::generate(&clock, &Rng::seeded(7));
	for id in [ENDED, OTHER] {
		registry.ephemeral_subscribe(
			id,
			connection,
			sink.clone(),
			(),
			None,
			Duration::zero(),
			Duration::zero(),
		);
	}
	end_remote_proxy(&registry, ENDED, result);
	let closed = sink.0.lock().clone();
	assert!(registry.close(OTHER), "the other subscription must still be open");
	assert!(!registry.close(ENDED), "the ended subscription must be gone");
	closed
}

#[test]
fn a_remote_stream_that_ends_closes_its_subscription_without_a_reason() {
	assert_eq!(end_with(Ok(())), vec![(ENDED, None)]);
}

#[test]
fn a_lost_connection_ends_the_remote_proxy_quietly() {
	assert_eq!(end_with(Err(error_with_code("CONNECTION_LOST"))), vec![(ENDED, None)]);
}

#[test]
fn any_other_remote_error_closes_only_its_subscription_and_names_the_reason() {
	// A panic here aborts the router, and every other subscriber on it is cut off.
	assert_eq!(end_with(Err(error_with_code("TRANSPORT"))), vec![(ENDED, Some("TRANSPORT".to_string()))]);
}

#[test]
fn only_item_errors_name_an_index() {
	let cases: Vec<(EphemeralSubscribeError<ValueError>, Option<usize>)> = vec![
		(EphemeralSubscribeError::Empty, None),
		(
			EphemeralSubscribeError::Create {
				index: 3,
				error: CreateEphemeralSubscriptionError::Execute(error_with_code("X")),
			},
			Some(3),
		),
		(
			EphemeralSubscribeError::RemoteConnect {
				index: 4,
				message: "down".to_string(),
			},
			Some(4),
		),
		(
			EphemeralSubscribeError::LeaseFailed {
				code: "TXN_012",
				message: "evicted".to_string(),
			},
			None,
		),
		(EphemeralSubscribeError::HydrationBackpressure, None),
		(
			EphemeralSubscribeError::HydrationFailed {
				index: 6,
				error: HydrateError::EphemeralSubscriptionNotFound,
				rql: "from a".to_string(),
				rows_max: HydrationRows::new(10),
			},
			Some(6),
		),
		(EphemeralSubscribeError::HydrationServiceUnavailable("gone".to_string()), None),
	];
	for (error, expected) in cases {
		assert_eq!(error.index(), expected, "{error:?}");
	}
}
