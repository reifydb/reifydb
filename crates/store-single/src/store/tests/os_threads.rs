// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread;

use super::*;

#[test]
fn a_scan_racing_flushes_never_returns_a_key_removed_before_it_began() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	for index in 0..KEYS {
		write_value(&mut store, &numbered(index), b"v");
	}
	assert!(store.flush_pending_blocking());
	let ordered =
		SingleVersionRangeRev::range_rev_batch(&store, &system_ctx(), EncodedKeyRange::all(), KEYS as u64)
			.unwrap();
	let keys: Vec<EncodedKey> = ordered.items.iter().map(|row| row.key.clone()).collect();

	let removed = AtomicUsize::new(0);
	thread::scope(|threads| {
		let mut writer = store.clone();
		let (removed, keys) = (&removed, &keys);
		threads.spawn(move || {
			for (index, encoded) in keys.iter().enumerate() {
				remove_key(&mut writer, &TaggedKey::decode(encoded).unwrap());
				removed.store(index + 1, Ordering::SeqCst);
				if index % 7 == 0 {
					assert!(writer.flush_pending_blocking());
				}
			}
		});
		while removed.load(Ordering::SeqCst) < KEYS {
			let removed_before = removed.load(Ordering::SeqCst);
			let batch = SingleVersionRangeRev::range_rev_batch(
				&store,
				&system_ctx(),
				EncodedKeyRange::all(),
				16,
			)
			.unwrap();
			for row in &batch.items {
				let index = keys.binary_search_by(|key| row.key.cmp(key)).unwrap();
				assert!(
					index >= removed_before,
					"key {index} came back after {removed_before} were removed"
				);
			}
		}
	});
}

#[test]
fn a_read_racing_flushes_never_sees_an_older_value_of_a_rewritten_key() {
	let (store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	let k = key("counter");
	let written = AtomicUsize::new(0);
	thread::scope(|threads| {
		let mut writer = store.clone();
		let flusher = store.clone();
		let (written, k) = (&written, &k);
		threads.spawn(move || {
			for value in 1..=WRITES {
				write_value(&mut writer, k, &(value as u64).to_be_bytes());
				written.store(value, Ordering::SeqCst);
			}
		});
		threads.spawn(move || {
			while written.load(Ordering::SeqCst) < WRITES {
				assert!(flusher.flush_pending_blocking());
			}
		});
		while written.load(Ordering::SeqCst) < WRITES {
			let floor = written.load(Ordering::SeqCst);
			if floor == 0 {
				continue;
			}
			let row = SingleVersionGet::get(&store, &system_ctx(), &[k.encode()]).unwrap().pop().flatten();
			let seen = u64::from_be_bytes(row.unwrap().bytes.as_ref().try_into().unwrap()) as usize;
			assert!(seen >= floor, "read value {seen} after value {floor} was already written");
		}
	});
}

#[test]
fn a_scan_racing_flushes_never_misses_a_row_written_before_it_began() {
	let (store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	let written = AtomicUsize::new(0);
	thread::scope(|threads| {
		let mut writer = store.clone();
		let written = &written;
		threads.spawn(move || {
			for index in 0..KEYS {
				write_value(&mut writer, &numbered(index), b"v");
				written.store(index + 1, Ordering::SeqCst);
				if index % 7 == 0 {
					assert!(writer.flush_pending_blocking());
				}
			}
		});
		while written.load(Ordering::SeqCst) < KEYS {
			let written_before = written.load(Ordering::SeqCst);
			let batch = SingleVersionRange::range_batch(
				&store,
				&system_ctx(),
				EncodedKeyRange::all(),
				KEYS as u64,
			)
			.unwrap();
			assert!(
				batch.items.len() >= written_before,
				"scan returned {} rows after {written_before} were written",
				batch.items.len()
			);
			let distinct: BTreeMap<&EncodedKey, ()> =
				batch.items.iter().map(|row| (&row.key, ())).collect();
			assert_eq!(distinct.len(), batch.items.len(), "a scan must return each row exactly once");
		}
	});
}
