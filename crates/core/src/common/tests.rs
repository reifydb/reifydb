// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn every_operator_class_round_trips_through_its_byte_and_zero_is_refused() {
	for class in [OperatorClass::Managed, OperatorClass::Unmanaged, OperatorClass::Nostate, OperatorClass::Windowed]
	{
		assert_eq!(OperatorClass::from_u8(class.to_u8()), Some(class));
	}
	assert_eq!(OperatorClass::from_u8(0), None);
	assert_eq!(OperatorClass::from_u8(5), None);
}

#[test]
fn every_window_size_domain_round_trips_through_its_byte_and_zero_is_refused() {
	for domain in [WindowSizeDomain::Time, WindowSizeDomain::Slots] {
		assert_eq!(WindowSizeDomain::from_u8(domain.to_u8()), Some(domain));
	}
	assert_eq!(WindowSizeDomain::from_u8(0), None);
	assert_eq!(WindowSizeDomain::from_u8(3), None);
}

fn requirements(kinds: &'static [&'static str]) -> WindowRequirements {
	WindowRequirements {
		takes_window: true,
		kinds,
		domain: WindowSizeDomain::Time,
		needs_pane: false,
	}
}

#[test]
fn every_published_kind_list_survives_the_bitmask() {
	for kinds in [
		&["tumbling"][..],
		&["rolling"],
		&["tumbling", "sliding"],
		&["tumbling", "sliding", "rolling"],
		&["tumbling", "sliding", "session"],
		&["tumbling", "sliding", "session", "rolling"],
		&[],
	] {
		let mask = requirements(kinds).kinds_bitmask().unwrap();
		assert_eq!(WindowRequirements::kinds_from_bitmask(mask), Some(kinds));
	}
}

#[test]
fn each_kind_owns_exactly_one_bit() {
	let bits: Vec<u32> = [&["tumbling"][..], &["sliding"], &["session"], &["rolling"]]
		.into_iter()
		.map(|kinds| requirements(kinds).kinds_bitmask().unwrap())
		.collect();
	assert_eq!(bits, vec![1, 2, 4, 8]);
}

#[test]
fn an_unknown_kind_name_or_bit_is_refused() {
	assert_eq!(requirements(&["hopping"]).kinds_bitmask(), None);
	assert_eq!(requirements(&["tumbling", "hopping"]).kinds_bitmask(), None);
	assert_eq!(WindowRequirements::kinds_from_bitmask(16), None);
	assert_eq!(WindowRequirements::kinds_from_bitmask(u32::MAX), None);
}
