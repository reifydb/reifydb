// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::factory::time::secs;

use super::*;
use crate::operator_with::{Windows, WithSpan};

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
		needs: WindowNeeds::NONE,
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

fn slot_carry() -> WindowRequirements {
	WindowRequirements {
		takes_window: true,
		kinds: &["tumbling"],
		domain: WindowSizeDomain::Slots,
		needs: WindowNeeds::CLOSE,
	}
}

fn slot_window(drop_span: Option<u64>, immutable: Option<u64>) -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			immutable.map(WithSpan::Slots),
		),
		drop: drop_span.map(WithSpan::Slots),
		forget: None,
	}
}

#[test]
fn a_slot_window_that_nothing_closes_is_refused_for_an_operator_that_needs_a_close() {
	// Without drop or immutable no window of a slot carry ever closes, so its state grows for the life of the flow.
	let err = slot_carry().check(&slot_window(None, None)).expect_err("must be refused");

	assert_eq!(err.diagnostic().code, "FLOW_101");
}

#[test]
fn a_drop_or_an_immutable_is_enough_to_close_a_slot_window() {
	// Either one closes windows, so refusing a flow that sets only one would reject a bounded flow.
	slot_carry().check(&slot_window(Some(2), None)).expect("a drop closes windows");
	slot_carry().check(&slot_window(None, Some(3))).expect("an immutable closes windows");
}

#[test]
fn a_time_window_always_closes_and_an_operator_that_needs_no_close_is_never_refused() {
	// A time window seals with a zero drop, so the check must never fire outside slot windows that need a close.
	let time = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(secs(60)),
			},
			None,
		),
		..ApplyWith::default()
	};
	let time_carry = WindowRequirements {
		domain: WindowSizeDomain::Time,
		..slot_carry()
	};
	let slot_plain = WindowRequirements {
		needs: WindowNeeds::NONE,
		..slot_carry()
	};

	time_carry.check(&time).expect("a time window closes on its own");
	slot_plain.check(&slot_window(None, None)).expect("an operator that needs no close takes any slot window");
}

#[test]
fn a_need_set_holds_exactly_the_needs_joined_into_it() {
	// A set that answers for a need it was never given refuses flows that are sound.
	let both = WindowNeeds::PANE.and(WindowNeeds::CLOSE);

	assert!(both.has(WindowNeeds::PANE) && both.has(WindowNeeds::CLOSE));
	assert!(!WindowNeeds::PANE.has(WindowNeeds::CLOSE));
	assert!(!WindowNeeds::CLOSE.has(WindowNeeds::PANE));
	assert!(!WindowNeeds::NONE.has(WindowNeeds::PANE) && !WindowNeeds::NONE.has(WindowNeeds::CLOSE));
}

#[test]
fn every_need_set_round_trips_through_its_bits_and_an_unknown_bit_is_refused() {
	// An unknown bit read as no need would mount an operator without a check it asked for.
	for needs in
		[WindowNeeds::NONE, WindowNeeds::PANE, WindowNeeds::CLOSE, WindowNeeds::PANE.and(WindowNeeds::CLOSE)]
	{
		assert_eq!(WindowNeeds::from_u32(needs.to_u32()), Some(needs));
	}
	assert_eq!(WindowNeeds::from_u32(1 << 2), None);
	assert_eq!(WindowNeeds::from_u32(u32::MAX), None);
}
