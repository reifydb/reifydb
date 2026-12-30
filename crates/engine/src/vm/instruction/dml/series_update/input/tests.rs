// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{delta::Delta, interface::catalog::id::buffer::SeriesId, key::series::SeriesRowKey};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_impl::multi::transaction::write::api::MultiWriteStorage;
use reifydb_value::util::cowvec::CowVec;

use super::*;

#[test]
fn an_update_hands_the_old_row_of_each_key_to_the_store() {
	// Without the old row the commit must look every updated row up again.
	let mut admin = create_test_admin_transaction();
	let key = |sequence: u64| -> TaggedKey {
		SeriesRowKey {
			storage: StorageId::series(SeriesId::persistent(1)),
			variant_tag: None,
			key: 1,
			sequence,
		}
		.into()
	};
	let row = |tag: u8| EncodedBytes(CowVec::new(vec![tag; 32]));

	write_posts(
		&mut Transaction::Admin(&mut admin),
		vec![key(1), key(2)],
		vec![row(11), row(12)],
		&[row(1), row(2)],
	)
	.unwrap();

	let pending = admin.cmd.as_ref().unwrap().pending_writes();
	for (sequence, post, old) in [(1, 11, 1), (2, 12, 2)] {
		let expected = Delta::Set {
			key: key(sequence),
			bytes: row(post),
			pre: SetPre::Present(row(old)),
		};
		assert_eq!(pending.get(&key(sequence)).unwrap().delta, expected);
	}
}
