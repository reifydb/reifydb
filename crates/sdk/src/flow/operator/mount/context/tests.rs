// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_flow_async::operator::host::TxnHostContext;
use reifydb_model::{common::CommitVersion, key::operator::state::GroupStateKey};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_testing::sdk::in_process::transaction::TestFlowTransaction;

use super::*;
use crate::flow::operator::context::{GuestState, Windowed};

#[test]
fn the_byte_accessors_refuse_a_key_that_frames_no_known_keyspace() {
	let mut txn = TestFlowTransaction::new(CommitVersion(1), Clock::Mock(MockClock::new(0)));
	let mut host = TxnHostContext::new(&mut txn, OperatorId(1));
	let mut ctx = InProcessContext::new(&mut host, OperatorId(1), &[]);
	let mut state = GuestContext::<Windowed>::window_state(&mut ctx);

	let unframed = GroupStateKey::bound_unchecked(EncodedKey::new(vec![0xFF, 0xFF, 0xFF]));

	let err = state.set_bytes(vec![(unframed.clone(), EncodedPodRow::new(&[1]))]).unwrap_err();
	assert!(
		err.to_string().contains("a keyspace its class owns"),
		"set_bytes must refuse an unframed key, got {err}"
	);
	assert!(
		state.get_bytes(from_ref(&unframed), &mut |_, _| Ok(())).is_err(),
		"get_bytes must refuse an unframed key too"
	);
	assert!(state.remove_bytes(from_ref(&unframed)).is_err(), "remove_bytes must refuse an unframed key too");
}
