// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::fingerprint::RowShapeFingerprint;
use reifydb_value::{
	util::hash::{Hash64, Hash128},
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use super::{Asc, Desc, Direction, KeyField, KeyScalar};
use crate::{
	key::{
		operator::state::group::GroupId,
		typed::{BoundedKey, DenseKey},
	},
	metrics::heap::HeapSize,
	state::{join::ContentVersion, timer::TimerKind},
};

fn walks_its_whole_domain<T: KeyScalar>(low: T, high: T) {
	assert_eq!(T::MIN.predecessor(), None, "MIN must have no predecessor");
	assert_eq!(T::MAX.successor(), None, "MAX must have no successor");
	assert!(T::MIN <= low && high <= T::MAX, "the probes must lie inside the declared bounds");
	assert!(low < high);
	let next = low.successor().expect("a value below MAX must have a successor");
	assert!(next > low);
	assert_eq!(next.predecessor(), Some(low), "predecessor must undo successor exactly");
}

#[test]
fn content_version_walks_its_whole_domain() {
	walks_its_whole_domain(ContentVersion(7), ContentVersion(9));
}

#[test]
fn row_shape_fingerprint_walks_its_whole_domain() {
	walks_its_whole_domain(RowShapeFingerprint(Hash64(7)), RowShapeFingerprint(Hash64(9)));
}

#[test]
fn hash128_walks_its_whole_domain() {
	walks_its_whole_domain(Hash128(7), Hash128(9));
}

#[test]
fn partition_walks_its_whole_domain() {
	let low = Partition::from_encoded(&[7]);
	let high = Partition::from_encoded(&[9]);
	assert!(Partition::MIN <= low && high <= Partition::MAX, "the probes must lie inside the declared bounds");
	assert!(low < high);
	let next = low.successor().expect("a value below MAX must have a successor");
	assert!(next > low && next < high);
	// the successor must be the closest longer key, otherwise a resumed scan skips partitions in between
	assert_eq!(next.as_bytes(), [7, 0]);
	assert_eq!(Partition::MAX.successor(), None, "MAX must have no successor");
}

#[test]
fn datetime_walks_its_whole_domain() {
	walks_its_whole_domain(DateTime::from_order(7), DateTime::from_order(9));
}

#[test]
fn timer_kind_walks_its_whole_domain() {
	walks_its_whole_domain(TimerKind::RowTtl, TimerKind::Tick);
}

#[test]
fn timer_kind_orders_by_its_repr_discriminant() {
	let mut kinds = [TimerKind::ForgetPass, TimerKind::Tick, TimerKind::Seal, TimerKind::RowTtl];
	kinds.sort();
	let discriminants: Vec<u8> = kinds.iter().map(|kind| *kind as u8).collect();
	assert_eq!(discriminants, vec![0, 1, 2, 3]);
}

#[test]
fn timer_kind_successor_stops_at_the_last_declared_variant() {
	assert_eq!(TimerKind::Tick.successor(), Some(TimerKind::ForgetPass));
	assert_eq!(TimerKind::ForgetPass.successor(), Some(TimerKind::SealSlice));
	assert_eq!(TimerKind::SealSlice.successor(), None);
	assert_eq!(TimerKind::Seal.predecessor(), None);
	assert_eq!(TimerKind::Seal.successor(), Some(TimerKind::RowTtl));
}

#[test]
fn datetime_orders_by_the_bits_the_key_column_stores() {
	assert!(DateTime::from_order(1) < DateTime::from_order(2));
	assert_eq!(<Desc<DateTime> as BoundedKey>::low(), Desc(DateTime::MAX));
	assert_eq!(<Asc<DateTime> as BoundedKey>::low(), Asc(DateTime::MIN));
}

#[test]
fn desc_of_every_new_scalar_starts_at_its_maximum() {
	assert_eq!(<Desc<Hash128> as BoundedKey>::low(), Desc(Hash128(u128::MAX)));
	assert_eq!(<Desc<Partition> as BoundedKey>::low(), Desc(Partition::PAST_EVERY_ENCODING));
	assert_eq!(<Desc<ContentVersion> as BoundedKey>::low(), Desc(ContentVersion(u64::MAX)));
	assert_eq!(<Desc<TimerKind> as BoundedKey>::low(), Desc(TimerKind::SealSlice));
}

#[test]
fn asc_orders_like_the_inner_value() {
	assert!(Asc(1) < Asc(2));
	assert!(Asc(2) > Asc(1));
	assert_eq!(Asc(1), Asc(1));
}

#[test]
fn desc_flips_the_inner_value() {
	assert!(Desc(1) > Desc(2));
	assert!(Desc(2) < Desc(1));
	assert_eq!(Desc(1), Desc(1));
}

#[test]
fn sorting_a_desc_column_yields_descending_inner_values() {
	let mut values = vec![Desc(3u64), Desc(1), Desc(2)];
	values.sort();
	assert_eq!(values, vec![Desc(3), Desc(2), Desc(1)]);
}

#[test]
fn sorting_an_asc_column_yields_ascending_inner_values() {
	let mut values = vec![Asc(3u64), Asc(1), Asc(2)];
	values.sort();
	assert_eq!(values, vec![Asc(1), Asc(2), Asc(3)]);
}

#[test]
fn direction_is_readable_from_the_wrapper_type() {
	assert_eq!(<Asc<u64> as KeyField>::DIRECTION, Direction::Asc);
	assert_eq!(<Desc<u64> as KeyField>::DIRECTION, Direction::Desc);
}

#[test]
fn heap_size_delegates_to_the_inner_value() {
	assert_eq!(Asc(1u64).heap_size(), 0);
	assert_eq!(Desc(1u64).heap_size(), 0);
	assert_eq!(Asc(vec![1u8, 2, 3]).heap_size(), vec![1u8, 2, 3].heap_size());
}

#[test]
fn asc_runs_the_inner_domain_forwards() {
	assert_eq!(<Asc<u64> as BoundedKey>::low(), Asc(u64::MIN));
	assert_eq!(Asc(5u64).successor(), Some(Asc(6)));
	assert_eq!(Asc(u64::MAX).successor(), None);
}

#[test]
fn desc_low_is_the_inner_maximum() {
	assert_eq!(<Desc<u64> as BoundedKey>::low(), Desc(u64::MAX));
	assert_eq!(<Desc<u8> as BoundedKey>::low(), Desc(u8::MAX));
}

#[test]
fn desc_successor_is_the_inner_predecessor() {
	assert_eq!(Desc(5u64).successor(), Some(Desc(4)));
	assert_eq!(Desc(1u64).successor(), Some(Desc(0)));
}

#[test]
fn desc_successor_runs_out_at_the_inner_minimum() {
	assert_eq!(Desc(0u64).successor(), None);
	assert_eq!(Desc(0u8).successor(), None);
}

#[test]
fn desc_low_and_successor_walk_the_whole_order() {
	let mut walk = vec![<Desc<u8> as BoundedKey>::low()];
	while let Some(next) = walk.last().unwrap().successor() {
		walk.push(next);
		if walk.len() > 4 {
			break;
		}
	}
	assert_eq!(walk, vec![Desc(255u8), Desc(254), Desc(253), Desc(252), Desc(251)]);
	assert!(walk.windows(2).all(|pair| pair[0] < pair[1]));
}

#[test]
fn byte_array_scalars_carry_across_bytes() {
	assert_eq!([0x00u8; 16].successor().unwrap()[15], 0x01);
	let mut carried = [0x00u8; 16];
	carried[15] = 0xff;
	let next = carried.successor().unwrap();
	assert_eq!(next[14], 0x01);
	assert_eq!(next[15], 0x00);
	assert_eq!(<[u8; 16] as KeyScalar>::MAX.successor(), None);
	assert_eq!(<[u8; 16] as KeyScalar>::MIN.predecessor(), None);
}

#[test]
fn group_and_row_number_scalars_bound_their_domains() {
	assert_eq!(<GroupId as KeyScalar>::MIN, GroupId::ROOT);
	assert_eq!(GroupId::MAX.successor(), None);
	assert_eq!(<Desc<GroupId> as BoundedKey>::low(), Desc(GroupId::MAX));
	assert_eq!(<RowNumber as KeyScalar>::MAX, RowNumber(u64::MAX));
	assert_eq!(RowNumber(0).predecessor(), None);
	assert_eq!(<Desc<RowNumber> as BoundedKey>::low(), Desc(RowNumber(u64::MAX)));
}
