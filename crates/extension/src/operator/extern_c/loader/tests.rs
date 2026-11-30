// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use core::ptr;

use reifydb_core::common::{OperatorClass, WindowSizeDomain};
use reifydb_sdk::{
	common::extern_c::wire::buffer::ExternCBuffer,
	flow::operator::extern_c::wire::descriptor::ExternCWindowRequirements,
};

use super::{decode_class, decode_unmanaged_because, decode_window};

fn window(kinds: u32, domain: u8) -> ExternCWindowRequirements {
	ExternCWindowRequirements {
		takes_window: 1,
		kinds,
		domain,
		needs_pane: 1,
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
	assert!(decoded.needs_pane);
	assert!(decode_window(&window(0b1_0000, 1)).is_err());
	assert!(decode_window(&window(0b1, 0)).is_err());
}

#[test]
fn only_a_non_null_reason_decodes_to_a_reason() {
	let reason = "frees its own rows";
	let present = ExternCBuffer {
		ptr: reason.as_ptr(),
		len: reason.len(),
		cap: reason.len(),
	};
	let absent = ExternCBuffer {
		ptr: ptr::null(),
		len: 0,
		cap: 0,
	};
	// SAFETY: `present` points at a live `&'static str` of `len` bytes and `absent` is null.
	unsafe {
		assert_eq!(decode_unmanaged_because(&present).as_deref(), Some(reason));
		assert_eq!(decode_unmanaged_because(&absent), None);
	}
}
