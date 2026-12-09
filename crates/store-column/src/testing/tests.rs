// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	panic::{AssertUnwindSafe, catch_unwind},
	path::PathBuf,
};

use reifydb_runtime::io::fs::{Fs, FsError, memory::MemoryFs};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};

use super::*;
use crate::{compress::Compressor, error::StoreColumnError, native::ColumnWriter, session::new_session};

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
	BlockData::new(StdArc::new(vec![("a".to_string(), ValueType::Int32, false)]), vec![column])
}

fn injected() -> ValueError {
	StoreColumnError::Fs {
		operation: "remove",
		source: FsError::Io {
			path: PathBuf::from("/column/1/00000000000000000001.borg"),
			message: "injected".to_string(),
		},
	}
	.into()
}

struct FailRemove;

impl ColumnHooks for FailRemove {
	fn on_remove(&self, _key: &BlockFileKey) -> RemoveOutcome {
		RemoveOutcome::Err(injected())
	}
}

struct CrashAt(u64);

impl ColumnHooks for CrashAt {
	fn on_call(&self, call: u64) -> Continue {
		if call == self.0 {
			Continue::Crash
		} else {
			Continue::Yes
		}
	}
}

#[test]
fn no_faults_passes_every_call_through() {
	let inner = FsColumnStore::new(Fs::Memory(MemoryFs::new()), PathBuf::from("/column")).unwrap();
	let store = TestingColumnStore::over(inner, StdArc::new(NoFaults));
	store.write(&KEY, &data(&[1, 2, 3])).unwrap();
	let read = store.open(&KEY).unwrap().expect("a written block must open").read(None).unwrap();
	assert_eq!(read.len(), 3, "the block must read back with every row");
	store.remove(&KEY).unwrap();
	assert!(store.open(&KEY).unwrap().is_none(), "a removed block must be gone");
}

#[test]
fn a_failing_remove_returns_its_error_and_keeps_the_file() {
	let inner = FsColumnStore::new(Fs::Memory(MemoryFs::new()), PathBuf::from("/column")).unwrap();
	let store = TestingColumnStore::over(inner, StdArc::new(FailRemove));
	store.write(&KEY, &data(&[1, 2, 3])).unwrap();
	assert_eq!(store.remove(&KEY).err(), Some(injected()), "remove must return the hook's error");
	assert!(store.open(&KEY).unwrap().is_some(), "a failed remove must leave the file in place");
}

#[test]
fn a_crash_hook_panics_at_the_named_call() {
	let inner = FsColumnStore::new(Fs::Memory(MemoryFs::new()), PathBuf::from("/column")).unwrap();
	let store = TestingColumnStore::over(inner, StdArc::new(CrashAt(3)));
	store.write(&KEY, &data(&[1, 2, 3])).unwrap();
	assert!(store.open(&KEY).unwrap().is_some(), "the second call must still pass");
	let payload = catch_unwind(AssertUnwindSafe(|| store.remove(&KEY))).expect_err("the third call must crash");
	assert_eq!(
		payload.downcast_ref::<String>().map(String::as_str),
		Some("simulated crash at column call 3"),
		"the crash must name the call it fired at"
	);
	assert!(store.open(&KEY).unwrap().is_some(), "a crash before the remove must leave the file in place");
}
