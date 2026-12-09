// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sub_core::{errors::CreateEphemeralSubscriptionError, handler::EphemeralSubscribeError};
use reifydb_sub_server::execute::ExecuteError;
use tonic::Code;

use super::ephemeral_subscribe_error_to_status;
use crate::error::EPHEMERAL_SUBSCRIBE_INDEX_HEADER;

#[test]
fn a_create_failure_names_its_item_in_a_header() {
	let status = ephemeral_subscribe_error_to_status(EphemeralSubscribeError::Create {
		index: 2,
		error: CreateEphemeralSubscriptionError::Execute(ExecuteError::Timeout),
	});

	assert_eq!(status.code(), Code::DeadlineExceeded);
	assert_eq!(status.metadata().get(EPHEMERAL_SUBSCRIBE_INDEX_HEADER).map(|v| v.to_str().unwrap()), Some("2"));
}

#[test]
fn a_lease_failure_sends_no_index_header() {
	let status = ephemeral_subscribe_error_to_status(EphemeralSubscribeError::LeaseFailed {
		code: "TXN_012",
		message: "evicted".to_string(),
	});

	assert!(status.metadata().get(EPHEMERAL_SUBSCRIBE_INDEX_HEADER).is_none(), "{:?}", status.metadata());
}
