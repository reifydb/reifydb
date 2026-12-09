// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_engine::ephemeral_subscription::HydrateError;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::ephemeral_subscription::hydration_rows::HydrationRows,
};

use super::EphemeralSubscribeError;
use crate::{errors::CreateEphemeralSubscriptionError, handler::remote::end_remote_proxy};

fn error_with_code(code: &str) -> ValueError {
	ValueError(Box::new(Diagnostic {
		code: code.to_string(),
		message: "remote stream ended".to_string(),
		..Default::default()
	}))
}

#[test]
fn a_lost_connection_ends_the_remote_proxy_quietly() {
	end_remote_proxy(Err(error_with_code("CONNECTION_LOST")));
}

#[test]
#[should_panic(expected = "remote subscription proxy failed")]
fn any_other_remote_error_panics_naming_the_proxy() {
	end_remote_proxy(Err(error_with_code("TRANSPORT")));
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
			EphemeralSubscribeError::InvalidRemoteId {
				index: 5,
			},
			Some(5),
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
