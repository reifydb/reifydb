// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::WindowKind;
use reifydb_value::value::duration::Duration;

use super::{SIZES, member_window, members_of, tumbling};

#[test]
fn a_member_list_with_a_session_member_is_refused_at_build() {
	// Fails when a session member is merged: it would run on the tumbling path with a gap as its size.
	let session = WindowKind::Session {
		gap: Duration::from_milliseconds(1_000).expect("a test gap is representable"),
	};

	let Err(error) = member_window(members_of(vec![tumbling(SIZES[0]), session])) else {
		panic!("a member list must refuse a session member");
	};

	assert!(
		error.to_string()
			.contains("member 1 holds a session window, a member list takes tumbling windows only"),
		"got: {error}"
	);
}

#[test]
fn an_empty_member_list_is_refused_at_build() {
	// Fails when an empty list builds: the node would swallow every batch and feed no child.
	let Err(error) = member_window(Vec::new()) else {
		panic!("a member list must refuse to be empty");
	};

	assert!(error.to_string().contains("holds no member"), "got: {error}");
}
