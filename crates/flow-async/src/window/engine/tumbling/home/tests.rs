// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	key::operator::state::{GroupStateKey, group::GroupId, group_key::IntoGroupStateKey},
	state::timer::StateStore,
};
use reifydb_value::{
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	factory::coord::event_coord_at_millis,
	operator::state::{seal::coord::Coord, tests::MockStore},
	window::{
		accumulator::{
			AccumulatorOp, CountedAccumulator, WindowAccumulator,
			tests::{SumAccumulator, events},
		},
		engine::{
			KeyspaceFamily, WindowStateKey,
			tumbling::{WindowSlot, home::SlotHome},
		},
	},
};

const HOST_KEY: &str = "8000000000000000fffffffffffffffffffffffffffffffeff";
const GUEST_KEY: &str = "8000000000000000fffffffffffffffffffffffffffffffee2ac77eb88cbc4b8d4ebce9b7632ae733b";
const AFTER_FIRST_ADD: &str = "0101000a0101";
const AFTER_SECOND_ADD: &str = "010100100202";

fn hex(bytes: &[u8]) -> String {
	bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn slot_after(adds: &[i64]) -> WindowSlot<SumAccumulator> {
	let mut acc = CountedAccumulator::new(SumAccumulator::default());
	for add in adds {
		acc.apply(&events([(AccumulatorOp::Add, *add)]));
	}
	WindowSlot {
		row: Some(RowNumber(1)),
		first_time: DateTime::from_epoch_millis(0).expect("representable"),
		acc,
		extra: (),
	}
}

fn stored(store: &mut MockStore, key: &GroupStateKey) -> Option<String> {
	store.state_get(from_ref(key)).unwrap().pop().flatten().map(|row| hex(row.as_slice()))
}

#[test]
fn a_plain_home_writes_reads_and_forgets_the_row_the_engine_wrote_before_the_seam() {
	// Without this a Plain home may write a slot row whose key or value bytes differ from the pre-seam engine row.
	for (family, slot, expected_key) in
		[(KeyspaceFamily::Host, Vec::new(), HOST_KEY), (KeyspaceFamily::Guest, vec![1u8, 2, 3], GUEST_KEY)]
	{
		let mut store = MockStore::default();
		let mut home = SlotHome::<SumAccumulator>::default();
		let id = GroupId::window(Hash128(1), event_coord_at_millis(0).to_order());
		let address = WindowStateKey::new(family, id, EncodedKey::new(slot));
		let key = (&address).into_group_state_key();
		assert_eq!(hex(key.as_slice()), expected_key, "{family:?}: the slot key moved");

		home.open(&mut store, from_ref(&address)).unwrap();
		assert!(home.load(0).unwrap().is_none(), "{family:?}: an unwritten slot must load as absent");
		home.store(0, &slot_after(&[5])).unwrap();
		assert_eq!(
			stored(&mut store, &key),
			None,
			"{family:?}: a stored slot must not reach the store before close"
		);
		home.close(&mut store).unwrap();
		assert_eq!(stored(&mut store, &key).as_deref(), Some(AFTER_FIRST_ADD), "{family:?}: first write");

		home.open(&mut store, from_ref(&address)).unwrap();
		let loaded = home.load(0).unwrap().expect("the stored slot loads back");
		assert_eq!(loaded.row, Some(RowNumber(1)));
		assert_eq!(loaded.first_time, DateTime::from_epoch_millis(0).expect("representable"));
		assert_eq!(loaded.acc.finalize(), Some(5));
		home.store(0, &slot_after(&[5, 3])).unwrap();
		home.close(&mut store).unwrap();
		assert_eq!(stored(&mut store, &key).as_deref(), Some(AFTER_SECOND_ADD), "{family:?}: second write");
		home.flush(&mut store).unwrap();

		let row = store.state_get(from_ref(&key)).unwrap().pop().flatten().expect("the slot row");
		home.forget(&mut store, family, &[(key.clone(), row)]).unwrap();
		assert_eq!(stored(&mut store, &key), None, "{family:?}: a forgotten slot must leave no row");
		assert!(store.contains_row_mapping(id), "{family:?}: a forgotten slot must keep its row number");
	}
}

#[test]
fn a_plain_home_refuses_a_slot_access_outside_an_open_batch() {
	// Without this a slot write made outside an open batch is dropped instead of failing the call.
	let mut store = MockStore::default();
	let mut home = SlotHome::<SumAccumulator>::default();
	assert!(home.load(0).is_err());
	assert!(home.store(0, &slot_after(&[1])).is_err());
	assert!(home.close(&mut store).is_err());
	let address =
		WindowStateKey::new(KeyspaceFamily::Host, GroupId::hashed(Hash128(2)), EncodedKey::new(Vec::new()));
	home.open(&mut store, from_ref(&address)).unwrap();
	assert!(home.flush(&mut store).is_err(), "a batch left open at flush loses its writes silently");
}
