// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use reifydb_core::common::{OperatorClass, WindowRequirements, WindowSizeDomain};
use reifydb_extension::operator::extern_c::loader::check_operator_abi_tag;
use reifydb_sdk::flow::operator::extern_c::wire::types::OPERATOR_ABI_TAG;

use super::{
	EXTERN_RUST_ABI_TAG, ExternRustOperatorDescriptor, assert_type_table_installed, check_extern_rust_abi_tag,
	loaded_info,
};

#[test]
fn extern_rust_abi_tag_accepts_match_rejects_mismatch() {
	assert!(check_extern_rust_abi_tag(EXTERN_RUST_ABI_TAG).is_ok());
	assert!(check_extern_rust_abi_tag(EXTERN_RUST_ABI_TAG ^ 0x1).is_err());
	assert!(check_extern_rust_abi_tag(0).is_err());
}

#[test]
fn extern_c_abi_tag_accepts_match_rejects_mismatch() {
	assert!(check_operator_abi_tag(OPERATOR_ABI_TAG).is_ok());
	assert!(check_operator_abi_tag(OPERATOR_ABI_TAG ^ 0x1).is_err());
	assert!(check_operator_abi_tag(0).is_err());
}

#[test]
fn extern_rust_and_extern_c_tags_do_not_accept_each_other() {
	assert_ne!(EXTERN_RUST_ABI_TAG, OPERATOR_ABI_TAG);
	assert!(check_extern_rust_abi_tag(OPERATOR_ABI_TAG).is_err());
	assert!(check_operator_abi_tag(EXTERN_RUST_ABI_TAG).is_err());
}

#[test]
fn the_loaded_info_carries_the_descriptor_class_window_and_reason() {
	let window = WindowRequirements {
		takes_window: true,
		kinds: &["sliding"],
		domain: WindowSizeDomain::Slots,
		needs_pane: true,
	};
	let descriptor = ExternRustOperatorDescriptor {
		abi_tag: EXTERN_RUST_ABI_TAG,
		name: "probe".to_string(),
		version: "0.0.1".to_string(),
		description: String::new(),
		capabilities: 0,
		input_columns: Vec::new(),
		output_columns: Vec::new(),
		class: OperatorClass::Unmanaged,
		window,
		unmanaged_because: Some("frees its own rows"),
	};
	let info = loaded_info(descriptor, Path::new("/probe.so"));
	assert_eq!(info.class, OperatorClass::Unmanaged);
	assert_eq!(info.window, window);
	assert_eq!(info.unmanaged_because, Some("frees its own rows"));
}

#[test]
#[should_panic(expected = "before the host installed its type table")]
fn a_library_entered_before_the_host_installs_its_type_table_panics() {
	// Without the check a library would intern into its own table and hand the host ids that name other types.
	assert_type_table_installed();
}
