// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{path::Path, sync::Arc};

use reifydb_runtime::io::fs::{
	Len, Pwrite,
	memory::SectorMask,
	testing::{FileId, ReadOutcome, TestingFs, TestingHooks},
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};

use super::*;
use crate::{
	compress::Compressor,
	native::{ColumnWriter, column_values},
};

const KEY: BlockFileKey = BlockFileKey {
	dir: 1,
	name: 1,
};

fn data(values: &[i32]) -> BlockData {
	let field_type = FieldType::from(ValueType::Int32);
	let mut writer = ColumnWriter::new(&field_type);
	for value in values {
		writer.append_value(Value::Int32(*value)).unwrap();
	}
	let column = Compressor::new(new_session()).compress(ValueType::Int32, field_type, writer.finish()).unwrap();
	BlockData::new(Arc::new(vec![("a".to_string(), ValueType::Int32, false)]), vec![column])
}

fn values(data: &BlockData) -> Vec<Value> {
	let session = new_session();
	let column = &data.columns[0];
	let mut out = Vec::new();
	for chunk in &column.chunks {
		out.extend(column_values(chunk, &column.field_type, &session).unwrap());
	}
	out
}

struct CorruptFirstSector;

impl TestingHooks for CorruptFirstSector {
	fn on_pread(&self, _file: FileId, _offset: u64, _len: usize) -> ReadOutcome {
		let mut mask = SectorMask::empty(1);
		mask.set(0);
		ReadOutcome::Corrupt(mask)
	}
}

#[test]
fn open_fails_on_a_garbage_file() {
	let memory = MemoryFs::new();
	let store = FsColumnStore::new(Fs::Memory(memory.clone()), PathBuf::from("/column")).unwrap();
	memory.mkdir(Path::new("/column/1")).unwrap();
	memory.create(Path::new("/column/1/00000000000000000001.borg"), 5).unwrap().pwrite(0, &[0xff; 5]).unwrap();
	match store.open(&KEY) {
		Err(err) => assert_eq!(err.0.code, "COL_019"),
		Ok(None) => panic!("a garbage file must fail open, not read as missing"),
		Ok(Some(_)) => panic!("a garbage file must fail open"),
	}
}

#[test]
fn open_fails_on_a_corrupt_read() {
	let fs = Fs::Testing(TestingFs::new(MemoryFs::new(), Arc::new(CorruptFirstSector)));
	let store = FsColumnStore::new(fs, PathBuf::from("/column")).unwrap();
	store.write(&KEY, &data(&[1, 2, 3])).unwrap();
	match store.open(&KEY) {
		Err(err) => assert_eq!(err.0.code, "COL_019"),
		Ok(None) => panic!("a corrupt read must fail open, not read as missing"),
		Ok(Some(_)) => panic!("a corrupt read must fail open"),
	}
}

#[test]
fn open_on_a_missing_key_returns_none() {
	let store = ColumnStore::memory().unwrap();
	store.write(&KEY, &data(&[1])).unwrap();
	let missing_file = BlockFileKey {
		dir: 1,
		name: 2,
	};
	let missing_dir = BlockFileKey {
		dir: 2,
		name: 1,
	};
	assert!(store.open(&missing_file).unwrap().is_none(), "a missing file in a known folder must be none");
	assert!(store.open(&missing_dir).unwrap().is_none(), "a key whose folder does not exist must be none");
}

#[test]
fn a_rewrite_of_the_same_key_reads_back_only_the_new_rows() {
	let memory = MemoryFs::new();
	let store = FsColumnStore::new(Fs::Memory(memory.clone()), PathBuf::from("/column")).unwrap();
	let first = data(&(0..1000).map(|i| (i * 7919) % 1_000_003).collect::<Vec<_>>());
	let second = data(&[9, 10]);
	let second_len = serialize_block(&second, store.session()).unwrap().len() as u64;
	assert!(
		serialize_block(&first, store.session()).unwrap().len() as u64 > second_len,
		"the first block must be the larger one, or truncation goes untested"
	);
	store.write(&KEY, &first).unwrap();
	store.write(&KEY, &second).unwrap();

	let read = store.open(&KEY).unwrap().expect("the rewritten block must exist").read(None).unwrap();

	assert_eq!(values(&read), vec![Value::Int32(9), Value::Int32(10)]);
	let len = memory.open(Path::new("/column/1/00000000000000000001.borg")).unwrap().len().unwrap();
	assert_eq!(len, second_len, "the file must shrink to the new block");
}
