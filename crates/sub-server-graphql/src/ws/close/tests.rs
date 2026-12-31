// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn every_reason_has_the_code_and_the_text_of_the_protocol() {
	// Clients decide by the code whether they try again, so a wrong one loops or gives up.
	for (reason, code, text) in [
		(CloseReason::GoingAway, 1001, "Going away"),
		(CloseReason::TooSlow, 1013, "Too slow"),
		(CloseReason::NotUnderstood("no type".to_string()), 4400, "no type"),
		(CloseReason::NotAcknowledged, 4401, "Unauthorized"),
		(CloseReason::Forbidden, 4403, "Forbidden"),
		(CloseReason::InitTimeout, 4408, "Connection initialisation timeout"),
		(CloseReason::IdInUse("a".to_string()), 4409, "Subscriber for a already exists"),
		(CloseReason::SecondInit, 4429, "Too many initialisation requests"),
	] {
		let frame = reason.frame();
		assert_eq!((u16::from(frame.code), frame.reason.as_str()), (code, text), "{reason:?}");
	}
}

#[test]
fn a_long_text_is_cut_at_a_character_to_fit_a_close_frame() {
	// A close frame carries at most 123 bytes of text, a longer one makes the send fail.
	let long = CloseReason::IdInUse("\u{e4}".repeat(5_000)).frame();
	assert!(long.reason.len() <= 123, "{}", long.reason.len());
	assert!(long.reason.starts_with("Subscriber for \u{e4}"));
}

#[test]
fn an_address_with_nothing_to_read_has_its_own_code() {
	// With the code of a wrong login, a client asks its user for a new password again and again.
	let frame = CloseReason::NotFound("nothing here".to_string()).frame();
	assert_eq!((u16::from(frame.code), frame.reason.as_str()), (4404, "nothing here"));
}
