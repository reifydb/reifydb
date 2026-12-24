// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::object::TableId;
use reifydb_value::util::cowvec::CowVec;

use super::*;
use crate::txn::{Batch, FlowBatch, FlowGet, Get};

#[derive(Debug, PartialEq, Eq)]
enum Call {
	Set(Vec<EncodedKey>, Vec<EncodedBytes>),
	Remove(Vec<EncodedKey>),
	SetWithPre(Vec<(TaggedKey, EncodedBytes, SetPre)>),
	RemoveWithPre(Vec<(TaggedKey, EncodedBytes)>),
	RemoveTagged(Vec<TaggedKey>),
}

#[derive(Default)]
struct Recording {
	calls: Vec<Call>,
	reads: usize,
}

impl Get for Recording {
	fn get_tagged(&mut self, keys: &[TaggedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		self.reads += 1;
		Ok(vec![None; keys.len()])
	}
}

impl Batch for Recording {
	fn set_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<(), ValueError> {
		self.calls.push(Call::SetWithPre(entries));
		Ok(())
	}

	fn remove_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.calls.push(Call::RemoveWithPre(entries));
		Ok(())
	}

	fn remove_tagged(&mut self, keys: Vec<TaggedKey>) -> Result<(), ValueError> {
		self.calls.push(Call::RemoveTagged(keys));
		Ok(())
	}
}

#[derive(Default)]
struct FlowRecording {
	calls: Vec<Call>,
	reads: usize,
}

impl FlowGet for FlowRecording {
	fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		self.reads += 1;
		Ok(vec![None; keys.len()])
	}
}

impl FlowBatch for FlowRecording {
	fn set(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.calls.push(Call::Set(keys, rows));
		Ok(())
	}

	fn remove(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		self.calls.push(Call::Remove(keys));
		Ok(())
	}
}

#[derive(Default)]
struct Defaulted(Vec<Call>);

impl FlowBatch for Defaulted {
	fn set(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.0.push(Call::Set(keys, rows));
		Ok(())
	}

	fn remove(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		self.0.push(Call::Remove(keys));
		Ok(())
	}
}

fn storage() -> StorageId {
	StorageId::from(TableId::persistent(9))
}

fn tagged(row: u64) -> TaggedKey {
	TableRowAddress {
		storage: storage(),
		partition: None,
		row: RowNumber(row),
	}
	.tagged()
}

fn encoded(row: u64) -> EncodedKey {
	tagged(row).encode()
}

fn bytes(value: u8) -> EncodedBytes {
	EncodedBytes(CowVec::new(vec![value]))
}

#[test]
fn an_update_with_pre_hands_the_exact_pre_image_of_every_row_to_the_transaction() {
	let mut txn = Recording::default();
	let rows = vec![(tagged(1), bytes(11), SetPre::Present(bytes(1))), (tagged(2), bytes(12), SetPre::Unknown)];
	let written = TableWriter::new(&mut txn).update(rows.clone()).unwrap();
	assert_eq!(txn.calls, vec![Call::SetWithPre(rows)]);
	assert_eq!(written.written, vec![bytes(11), bytes(12)]);
	assert!(written.replaced.is_empty(), "no update caller reads it, so it must not cost a clone per row");
	assert_eq!(txn.reads, 0, "the caller owns the committed read, the writer must not read");
}

#[test]
fn a_delete_with_pre_hands_every_pre_image_to_the_transaction_and_returns_them() {
	let mut txn = Recording::default();
	let rows = vec![(tagged(1), bytes(1)), (tagged(2), bytes(2))];
	let written = TableWriter::new(&mut txn).delete(rows.clone()).unwrap();
	assert_eq!(txn.calls, vec![Call::RemoveWithPre(rows)]);
	assert_eq!(written.replaced, vec![bytes(1), bytes(2)]);
	assert!(written.written.is_empty());
	assert_eq!(txn.reads, 0);
}

#[test]
fn an_insert_with_pre_marks_rows_absent_and_index_entries_unknown_in_one_call() {
	let mut txn = Recording::default();
	let written =
		TableWriter::new(&mut txn).insert(vec![(tagged(1), bytes(1))], vec![(tagged(7), bytes(7))]).unwrap();
	assert_eq!(
		txn.calls,
		vec![Call::SetWithPre(vec![
			(tagged(1), bytes(1), SetPre::Absent),
			(tagged(7), bytes(7), SetPre::Unknown),
		])]
	);
	assert_eq!(written.written, vec![bytes(1)], "index entries are not rows the caller hooks on");
	assert!(written.replaced.is_empty());
}

#[derive(Default)]
struct Marking {
	absent: Vec<EncodedKey>,
	plain: Vec<EncodedKey>,
}

impl FlowGet for Marking {
	fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		Ok(vec![None; keys.len()])
	}
}

impl FlowBatch for Marking {
	fn set(&mut self, keys: Vec<EncodedKey>, _rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.plain.extend(keys);
		Ok(())
	}

	fn remove(&mut self, _keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		Ok(())
	}

	fn set_absent(&mut self, keys: Vec<EncodedKey>, _rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.absent.extend(keys);
		Ok(())
	}
}

#[test]
fn a_flow_insert_marks_its_rows_absent_and_an_update_does_not() {
	// Without the mark on inserts only, the commit either reads every new row or trusts an update blindly.
	let mut txn = Marking::default();
	let mut writer = FlowTableWriter::new(&mut txn);
	writer.insert(vec![encoded(1), encoded(2)], vec![bytes(1), bytes(2)]).unwrap();
	writer.update(vec![(encoded(3), encoded(3), bytes(3))]).unwrap();

	assert_eq!(txn.absent, vec![encoded(1), encoded(2)]);
	assert_eq!(txn.plain, vec![encoded(3)]);
}

#[test]
fn the_flow_paths_never_read_and_never_touch_the_pre_image_seam() {
	let mut txn = FlowRecording::default();
	let mut writer = FlowTableWriter::new(&mut txn);
	writer.insert(vec![encoded(1)], vec![bytes(1)]).unwrap();
	writer.update(vec![(encoded(1), encoded(1), bytes(2))]).unwrap();
	writer.delete(vec![encoded(1)]).unwrap();
	assert_eq!(txn.reads, 0);
	assert_eq!(
		txn.calls,
		vec![
			Call::Set(vec![encoded(1)], vec![bytes(1)]),
			Call::Set(vec![encoded(1)], vec![bytes(2)]),
			Call::Remove(vec![encoded(1)]),
		]
	);
}

#[test]
fn a_flow_update_removes_a_moved_key_first_and_lets_a_later_post_key_win_over_an_earlier_remove() {
	let mut txn = FlowRecording::default();
	FlowTableWriter::new(&mut txn)
		.update(vec![(encoded(1), encoded(2), bytes(21)), (encoded(3), encoded(1), bytes(13))])
		.unwrap();
	assert_eq!(
		txn.calls,
		vec![
			Call::Remove(vec![encoded(3)]),
			Call::Set(vec![encoded(1), encoded(2)], vec![bytes(13), bytes(21)]),
		]
	);
}

#[test]
fn a_transaction_without_pre_images_routes_with_pre_writes_to_its_flow_batch() {
	let mut txn = Defaulted::default();
	txn.set_with_pre(vec![(tagged(1), bytes(1), SetPre::Present(bytes(9)))]).unwrap();
	txn.remove_with_pre(vec![(tagged(2), bytes(2))]).unwrap();
	assert_eq!(txn.0, vec![Call::Set(vec![encoded(1)], vec![bytes(1)]), Call::Remove(vec![encoded(2)])]);
}

#[test]
fn the_address_builds_the_same_key_tagged_and_encoded_for_each_partition_form() {
	for partition in [None, Some(Partition::from_encoded(&[5]))] {
		let address = TableRowAddress {
			storage: storage(),
			partition,
			row: RowNumber(3),
		};
		assert_eq!(address.clone().tagged().encode().as_slice(), address.encoded(None).as_slice());
	}
}
