// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_engine::subscription::HydrateError;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::subscription::hydration_rows::HydrationRows,
};

use super::SubscribeError;
use crate::{errors::CreateSubscriptionError, handler::remote::end_remote_proxy};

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
	let cases: Vec<(SubscribeError<ValueError>, Option<usize>)> = vec![
		(SubscribeError::Empty, None),
		(
			SubscribeError::Create {
				index: 3,
				error: CreateSubscriptionError::Execute(error_with_code("X")),
			},
			Some(3),
		),
		(
			SubscribeError::RemoteConnect {
				index: 4,
				message: "down".to_string(),
			},
			Some(4),
		),
		(
			SubscribeError::InvalidRemoteId {
				index: 5,
			},
			Some(5),
		),
		(
			SubscribeError::LeaseFailed {
				code: "TXN_012",
				message: "evicted".to_string(),
			},
			None,
		),
		(SubscribeError::HydrationBackpressure, None),
		(
			SubscribeError::HydrationFailed {
				index: 6,
				error: HydrateError::SubscriptionNotFound,
				rql: "from a".to_string(),
				rows_max: HydrationRows::new(10),
			},
			Some(6),
		),
		(SubscribeError::HydrationServiceUnavailable("gone".to_string()), None),
	];
	for (error, expected) in cases {
		assert_eq!(error.index(), expected, "{error:?}");
	}
}
