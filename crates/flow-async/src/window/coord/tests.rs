// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::encode};
use reifydb_core::{
	common::{WindowKind, WindowSize},
	operator_with::{Windows, WithSpan},
};
use reifydb_value::value::duration::Duration;

use super::*;
use crate::{operator::state::tests::MockStore, window::span::WindowSpan};

fn secs(n: i64) -> Duration {
	Duration::from_seconds(n).unwrap()
}

struct Row {
	time: DateTime,
	other_column: DateTime,
}

impl TimeStamped for Row {
	fn row_time(&self) -> DateTime {
		self.time
	}
}

#[test]
fn of_reads_the_row_time_and_not_another_column() {
	let row = Row {
		time: DateTime::from_millis(5_000),
		other_column: DateTime::from_millis(9_999),
	};

	assert_eq!(ByDateTime::of(&row).0, DateTime::from_millis(5_000));
	assert_ne!(ByDateTime::of(&row).0, row.other_column);
}

#[test]
fn event_coordinates_order_by_instant() {
	let early = ByDateTime::of(&DateTime::from_millis(1));
	let late = ByDateTime::of(&DateTime::from_millis(2));

	assert!(early < late);
}

#[test]
fn a_slot_encodes_to_the_same_bytes_as_the_bare_number_it_replaced() {
	let value = 0x0123_4567_89AB_CDEFu64;

	let wrapped = encode(&ByU8(value)).expect("encode");
	let bare = encode(&value).expect("encode");

	assert_eq!(wrapped.body(), bare.body(), "the newtype changed the persisted layout");
}

#[test]
fn slot_arithmetic_counts_slots() {
	let coord = ByU8(100);

	assert_eq!(coord.saturating_sub_span(SlotSpan::of(64)), ByU8(36));
	assert_eq!(coord.add_span(SlotSpan::of(5)), ByU8(105));
	assert_eq!(coord.span_since(ByU8(60)), SlotSpan::of(40));
}

#[test]
fn a_slot_below_its_own_span_has_no_earlier_coordinate_rather_than_wrapping() {
	let coord = ByU8(10);

	assert_eq!(coord.checked_sub_span(SlotSpan::of(11)), None);
	assert_eq!(coord.checked_sub_span(SlotSpan::of(10)), Some(ByU8(0)));
	assert_eq!(coord.saturating_sub_span(SlotSpan::of(11)), ByU8(0));
}

#[test]
fn a_slot_seals_without_the_wheel() {
	assert!(!<ByU8 as SealDomain>::arms_timer());
}

#[test]
fn a_slot_window_seals_after_its_size_plus_drop() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(64),
			},
			None,
		),
		drop: Some(WithSpan::Slots(6)),
		forget: None,
	};

	assert_eq!(ByU8::seal_span_of(&with).unwrap(), Some(SlotSpan::of(70)));
}

#[test]
fn a_slot_window_without_drop_never_seals() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(64),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	assert_eq!(ByU8::seal_span_of(&with).unwrap(), None);
}

#[test]
fn a_slot_window_rejects_a_duration_drop() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(64),
			},
			None,
		),
		drop: Some(WithSpan::Duration(secs(30))),
		forget: None,
	};

	assert!(ByU8::seal_span_of(&with).is_err());
}

#[test]
fn a_slot_operator_watermark_moves_inline_from_the_batch_and_only_forward() {
	let mut store = MockStore::default();

	assert_eq!(ByU8::operator_watermark(&mut store).unwrap(), ByU8(0));

	ByU8::observe(&mut store, ByU8(90), SlotSpan::ZERO).unwrap();
	ByU8::observe(&mut store, ByU8(30), SlotSpan::ZERO).unwrap();

	assert_eq!(ByU8::operator_watermark(&mut store).unwrap(), ByU8(90));
	assert_eq!(ByU8::first_admitted(ByU8(90), SlotSpan::of(64)), ByU8(26));
}

#[test]
fn the_slot_settings_read_slots_and_default_drop_to_zero() {
	let declared = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			Some(WithSpan::Slots(2)),
		),
		drop: Some(WithSpan::Slots(4)),
		forget: None,
	};
	let omitted = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	let declared = ByU8::window_settings_of(&declared).unwrap();
	let omitted = ByU8::window_settings_of(&omitted).unwrap();

	assert_eq!(declared.size, Some(SlotSpan::of(10)));
	assert_eq!(declared.drop, SlotSpan::of(4));
	assert_eq!(declared.immutable, Some(SlotSpan::of(2)));
	assert_eq!(declared.pane, None);
	assert_eq!(omitted.drop, SlotSpan::ZERO);
	assert_eq!(omitted.immutable, None);
}

#[test]
fn the_slot_settings_refuse_a_missing_window_and_a_duration_size() {
	let duration = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(secs(60)),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	assert!(ByU8::window_settings_of(&ApplyWith::default()).is_err());
	assert!(ByU8::window_settings_of(&duration).is_err());
}

#[test]
fn the_slot_settings_carry_the_slide_of_a_sliding_window() {
	let sliding = ApplyWith {
		windows: Windows::Single(
			WindowKind::Sliding {
				size: WindowSize::Slots(10),
				slide: WindowSize::Slots(4),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	let settings = ByU8::window_settings_of(&sliding).unwrap();

	assert_eq!(settings.size, Some(SlotSpan::of(10)));
	assert_eq!(settings.slide, Some(SlotSpan::of(4)));
}

#[test]
fn a_by_datetime_span_encodes_to_the_same_bytes_as_the_raw_datetime_span_it_replaced() {
	let (start, end) = (DateTime::from_millis(1_000), DateTime::from_millis(2_000));

	let wrapped = encode(&WindowSpan {
		start: ByDateTime(start),
		end: ByDateTime(end),
	})
	.expect("encode");
	let bare = encode(&WindowSpan {
		start,
		end,
	})
	.expect("encode");

	assert_eq!(wrapped.body(), bare.body(), "the newtype changed the persisted span layout");
}

#[test]
fn a_by_datetime_writes_the_same_key_bytes_as_the_raw_datetime() {
	let at = DateTime::from_ymd_hms(2024, 1, 15, 10, 30, 25).unwrap();

	let key = ByDateTime(at).extend_key(EncodedKey::builder().u32(7u32)).build();

	assert_eq!(key, EncodedKey::builder().u32(7u32).datetime(&at).build());
}

#[test]
fn a_by_u8_writes_the_same_key_bytes_as_the_bare_u64() {
	let key = ByU8(42).extend_key(EncodedKey::builder().u32(7u32)).build();

	assert_eq!(key, EncodedKey::builder().u32(7u32).u64(42u64).build());
}

#[test]
fn floor_to_aligns_onto_span_boundaries() {
	assert_eq!(ByU8(0).floor_to(SlotSpan::of(4)), ByU8(0));
	assert_eq!(ByU8(3).floor_to(SlotSpan::of(4)), ByU8(0));
	assert_eq!(ByU8(4).floor_to(SlotSpan::of(4)), ByU8(4));
	assert_eq!(ByU8(7).floor_to(SlotSpan::of(4)), ByU8(4));
	assert_eq!(ByU8(9).floor_to(SlotSpan::of(1)), ByU8(9));
}

#[test]
fn maximum_is_the_largest_by_u8() {
	assert_eq!(<ByU8 as Coord>::MAX, ByU8(u64::MAX));
	assert!(ByU8(u64::MAX - 1) < <ByU8 as Coord>::MAX);
}

#[test]
fn the_order_is_the_value_itself() {
	for value in [0u64, 1, 281_474_976_710_656, u64::MAX] {
		assert_eq!(ByU8(value).to_order(), value);
		assert_eq!(<ByU8 as Coord>::from_order(value), ByU8(value));
	}
}

#[test]
fn a_by_u8_is_its_own_order_key() {
	let coord = ByU8(7);

	assert_eq!(coord.order_key(), coord);
}

#[test]
fn the_first_admitted_trails_the_operator_watermark_by_the_lag() {
	assert_eq!(<ByU8 as SealDomain>::first_admitted(ByU8(100), SlotSpan::of(32)), ByU8(68));
	assert_eq!(<ByU8 as SealDomain>::first_admitted(ByU8(100), SlotSpan::ZERO), ByU8(100));
}

#[test]
fn the_first_admitted_clamps_at_genesis() {
	assert_eq!(<ByU8 as SealDomain>::first_admitted(ByU8(5), SlotSpan::of(32)), ByU8(0));
}

#[test]
fn an_empty_ledger_reads_as_genesis() {
	let mut store = MockStore::default();

	assert_eq!(<ByU8 as SealDomain>::operator_watermark(&mut store).unwrap(), ByU8(0));
}

#[test]
fn observing_a_by_u8_never_arms_a_timer() {
	let mut store = MockStore::recording_timers();

	<ByU8 as SealDomain>::observe(&mut store, ByU8(900), SlotSpan::of(32)).unwrap();

	assert!(store.timers().is_empty());
}

#[test]
fn a_by_u8_heap_size_is_zero() {
	assert_eq!(ByU8(u64::MAX).heap_size(), 0);
}

#[test]
fn a_by_u8_seal_span_needs_a_window() {
	assert!(<ByU8 as SealDomain>::seal_span_of(&ApplyWith::default()).is_err());
}

#[test]
fn a_by_u8_seal_span_refuses_a_duration_size() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(secs(60)),
			},
			None,
		),
		drop: Some(WithSpan::Slots(6)),
		forget: None,
	};

	assert!(<ByU8 as SealDomain>::seal_span_of(&with).is_err());
}

#[test]
fn a_by_u8_is_sized_in_slots() {
	assert_eq!(<ByU8 as SealDomain>::SIZE_DOMAIN, WindowSizeDomain::Slots);
}
