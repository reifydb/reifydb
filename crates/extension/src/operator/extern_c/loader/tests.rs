// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::{OperatorClass, WindowNeeds, WindowSizeDomain};
use reifydb_sdk::flow::operator::extern_c::wire::descriptor::ExternCWindowRequirements;

use super::{decode_class, decode_window};

fn window(kinds: u32, domain: u8) -> ExternCWindowRequirements {
	ExternCWindowRequirements {
		takes_window: 1,
		kinds,
		domain,
		needs: 1,
	}
}

#[test]
fn an_unknown_class_byte_fails_the_load() {
	assert_eq!(decode_class(2).unwrap(), OperatorClass::Unmanaged);
	assert!(decode_class(0).is_err());
	assert!(decode_class(5).is_err());
}

#[test]
fn a_window_decodes_every_field_and_refuses_unknown_kinds_or_domain() {
	let decoded = decode_window(&window(0b1011, 2)).unwrap();
	assert!(decoded.takes_window);
	assert_eq!(decoded.kinds, &["tumbling", "sliding", "rolling"]);
	assert_eq!(decoded.domain, WindowSizeDomain::Slots);
	assert!(decoded.needs.has(WindowNeeds::PANE));
	assert!(decode_window(&window(0b1_0000, 1)).is_err());
	assert!(decode_window(&window(0b1, 0)).is_err());
}

#[test]
fn an_unknown_window_need_bit_fails_the_load() {
	// A need this build cannot check must never be dropped, otherwise the operator mounts unchecked.
	let mut declared = window(0b1000, 1);
	declared.needs = 1 << 2;

	assert!(decode_window(&declared).is_err());

	declared.needs = 0b11;
	let decoded = decode_window(&declared).unwrap();
	assert!(decoded.needs.has(WindowNeeds::PANE) && decoded.needs.has(WindowNeeds::CLOSE));
}
