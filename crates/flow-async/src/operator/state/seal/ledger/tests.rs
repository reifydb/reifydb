// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::state::timer::TimerKind;

use super::*;
use crate::operator::state::tests::MockStore;

fn timer(millis: i64) -> Timer {
	Timer {
		due: DateTime::from_millis(millis),
		kind: TimerKind::Seal,
		key: EncodedKey::new(b"bucket".as_slice()),
	}
}

#[test]
fn the_timer_seal_path_never_opens_to_arriving_data() {
	let mut store = MockStore::default();

	let sealed = SealLedger::advance(&mut store, FiredAt::of(&timer(5_000))).unwrap();

	assert_eq!(sealed, SealedThrough::from_order(DateTime::from_millis(5_000).to_order()));
}

#[test]
fn two_timers_at_one_instant_seal_identically_whatever_key_they_carry() {
	let keyed = Timer {
		due: DateTime::from_millis(5_000),
		kind: TimerKind::Seal,
		key: EncodedKey::new(b"some-window".as_slice()),
	};
	let keyless = Timer {
		due: DateTime::from_millis(5_000),
		kind: TimerKind::Seal,
		key: EncodedKey::new(Vec::new()),
	};

	assert_eq!(FiredAt::of(&keyed), FiredAt::of(&keyless));

	let mut keyed_store = MockStore::default();
	let mut keyless_store = MockStore::default();
	assert_eq!(
		SealLedger::advance(&mut keyed_store, FiredAt::of(&keyed)).unwrap(),
		SealLedger::advance(&mut keyless_store, FiredAt::of(&keyless)).unwrap()
	);
}

#[test]
fn an_empty_ledger_reads_as_none_rather_than_the_epoch() {
	let mut store = MockStore::default();

	assert!(SealLedger::read_order(&mut store).unwrap().is_none());
}

#[test]
fn the_ledger_only_moves_forward() {
	let mut store = MockStore::default();

	SealLedger::advance(&mut store, FiredAt::of(&timer(9_000))).unwrap();
	let after_earlier = SealLedger::advance(&mut store, FiredAt::of(&timer(3_000))).unwrap();

	assert_eq!(after_earlier, SealedThrough::from_order(DateTime::from_millis(9_000).to_order()));
	assert_eq!(SealLedger::read_order(&mut store).unwrap(), Some(DateTime::from_millis(9_000).to_order()));
}

#[test]
fn the_ledger_lives_in_the_root_group_and_carries_no_suffix() {
	let key = seal_ledger_key();
	let (group, keyspace, suffix) =
		OperatorStateKey::decode_inner(key.as_encoded().as_bytes()).expect("structured key");

	assert_eq!(group, GroupId::ROOT);
	assert_eq!(keyspace, KeyspaceId::SEAL_LEDGER);
	assert!(suffix.is_empty());
}
