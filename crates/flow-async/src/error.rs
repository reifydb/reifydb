// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	error::diagnostic::flow::state::{
		flow_guest_key_too_wide, flow_pending_state_key_undecodable, flow_state_decode_failed,
		flow_state_encode_failed, flow_state_key_unframed,
	},
	interface::catalog::flow::OperatorId,
};
use reifydb_value::error::{Diagnostic, IntoDiagnostic, ValueError};

#[derive(Debug, thiserror::Error)]
pub enum FlowAsyncError {
	#[error("failed to serialize flow operator state '{state}': {cause}")]
	Encode {
		state: &'static str,
		cause: String,
	},

	#[error("failed to deserialize flow operator state '{state}': {cause}")]
	Decode {
		state: &'static str,
		cause: String,
	},

	#[error("a guest row mapping key is {len} bytes, the key holds at most 16")]
	GuestKeyTooWide {
		len: usize,
	},

	#[error("operator {operator:?} holds a state key with no valid frame")]
	StateKeyUnframed {
		operator: OperatorId,
		key: EncodedKey,
	},
	#[error("a pending operator state write carries a key with no operator")]
	PendingStateKeyUndecodable {
		key: EncodedKey,
	},
}

impl IntoDiagnostic for FlowAsyncError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			FlowAsyncError::Encode {
				state,
				cause,
			} => flow_state_encode_failed(state, cause),
			FlowAsyncError::Decode {
				state,
				cause,
			} => flow_state_decode_failed(state, cause),
			FlowAsyncError::GuestKeyTooWide {
				len,
			} => flow_guest_key_too_wide(len),
			FlowAsyncError::StateKeyUnframed {
				operator,
				key,
			} => flow_state_key_unframed(operator, &key),
			FlowAsyncError::PendingStateKeyUndecodable {
				key,
			} => flow_pending_state_key_undecodable(&key),
		}
	}
}

impl From<FlowAsyncError> for ValueError {
	fn from(err: FlowAsyncError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
