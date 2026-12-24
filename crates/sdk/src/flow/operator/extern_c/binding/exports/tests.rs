// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::{WindowNeeds, WindowRequirements, WindowSizeDomain};

use super::window_to_extern_c;

#[test]
fn every_window_field_reaches_the_c_descriptor() {
	let window = window_to_extern_c(
		"probe",
		WindowRequirements {
			takes_window: true,
			kinds: &["rolling"],
			domain: WindowSizeDomain::Slots,
			needs: WindowNeeds::PANE,
		},
	);
	assert_eq!((window.takes_window, window.kinds, window.needs), (1, 0b1000, 1));
	assert_eq!(WindowSizeDomain::from_u8(window.domain), Some(WindowSizeDomain::Slots));
}

#[test]
#[should_panic(expected = "probe: window kinds")]
fn a_kind_the_c_abi_cannot_carry_fails_the_export() {
	window_to_extern_c(
		"probe",
		WindowRequirements {
			takes_window: true,
			kinds: &["hopping"],
			domain: WindowSizeDomain::Time,
			needs: WindowNeeds::NONE,
		},
	);
}
