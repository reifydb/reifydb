// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_value::error::Diagnostic;

use crate::{error::diagnostic::flow::flow_diagnostic, interface::catalog::flow::OperatorId};
pub fn flow_state_encode_failed(state: &str, cause: String) -> Diagnostic {
	flow_diagnostic(
		"FLOW_021",
		format!("failed to serialize flow operator state '{}': {}", state, cause),
		"An operator failed to encode its persistent state. This usually indicates a bug in the operator's \
		 state serialization, not user input.",
	)
}

pub fn flow_state_decode_failed(state: &str, cause: String) -> Diagnostic {
	flow_diagnostic(
		"FLOW_022",
		format!("failed to deserialize flow operator state '{}': {}", state, cause),
		"An operator failed to decode its persistent state. This may indicate on-disk state corruption or a \
		 state-format change between versions.",
	)
}

pub fn flow_state_key_unframed(operator: OperatorId, key: &EncodedKey) -> Diagnostic {
	let mut diagnostic = flow_diagnostic(
		"FLOW_090",
		format!("operator {} holds a state key with no valid frame", operator.0),
		"Every stored operator state key must carry a group, a known keyspace and its suffix, otherwise a range \
		 read would skip the row and the forget pass would never free it.",
	);
	diagnostic.notes = vec![format!("key: {}", hex(key))];
	diagnostic
}

pub fn flow_pending_state_key_undecodable(key: &EncodedKey) -> Diagnostic {
	let mut diagnostic = flow_diagnostic(
		"FLOW_091",
		"a pending operator state write carries a key with no operator".to_string(),
		"Every operator state write must name its operator, otherwise the commit routes it to neither the operator \
		 store nor the row store and the write is lost.",
	);
	diagnostic.notes = vec![format!("key: {}", hex(key))];
	diagnostic
}

fn hex(key: &EncodedKey) -> String {
	key.as_slice().iter().map(|byte| format!("{:02x}", byte)).collect()
}

pub fn flow_guest_key_too_wide(len: usize) -> Diagnostic {
	flow_diagnostic(
		"FLOW_051",
		format!("a guest row mapping key is {} bytes, the key holds at most 16", len),
		"A guest operator supplied a row mapping key wider than the key can hold. Shorten the key or hash it \
		 to sixteen bytes before passing it; the host refuses it rather than truncating it, because a \
		 truncated key silently collides with every other key sharing its first sixteen bytes.",
	)
}

pub fn flow_state_batch_key_unframed(len: usize) -> Diagnostic {
	flow_diagnostic(
		"FLOW_086",
		format!("a batch state key of {} bytes names no known keyspace", len),
		"Batch state writes take only keys framed with a registered keyspace; the empty key is a range bound, \
		 never a key.",
	)
}
