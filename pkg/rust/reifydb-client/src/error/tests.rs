// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{Diagnostic, ValueError};

use super::ClientError;

#[test]
fn maps_variants_to_stable_diagnostic_codes() {
	// Callers and the wire_format_validation test match on these codes; they must not
	// drift when a variant is added or reordered.
	let cases = [
		(ClientError::ConnectionLost, "CONNECTION_LOST", "Connection lost"),
		(ClientError::Timeout, "TIMEOUT", "Operation timed out"),
		(ClientError::NotAuthenticated("bad token".to_string()), "AUTH_FAILED", "bad token"),
		(
			ClientError::UnsupportedWireFormat("WireFormat::Results is not supported".to_string()),
			"INVALID_FORMAT",
			"WireFormat::Results is not supported",
		),
		(ClientError::UnexpectedResponse("weird".to_string()), "UNEXPECTED_RESPONSE", "weird"),
		(ClientError::Decode("bad bytes".to_string()), "DECODE", "bad bytes"),
		(ClientError::Encode("bad value".to_string()), "ENCODE", "bad value"),
		(ClientError::Transport("socket died".to_string()), "TRANSPORT", "socket died"),
	];

	for (err, expected_code, expected_message) in cases {
		let error: ValueError = err.into();
		assert_eq!(error.0.code, expected_code);
		assert_eq!(error.0.message, expected_message);
	}
}

#[test]
fn server_variant_passes_the_diagnostic_through_unchanged() {
	// A server-relayed diagnostic carries fields (help, notes) the category variants never
	// set; the round trip must preserve them, not just code + message.
	let original = Diagnostic {
		code: "SOME_SERVER_CODE".to_string(),
		message: "server said no".to_string(),
		help: Some("try again".to_string()),
		notes: vec!["note one".to_string()],
		..Default::default()
	};

	let round_tripped: ValueError = ClientError::from(ValueError(Box::new(original.clone()))).into();

	assert_eq!(*round_tripped.0, original);
}
