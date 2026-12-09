// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{path::Path, sync::Arc};

use reifydb_runtime::io::fs::{Create, Open, Pwrite, memory::MemoryFs};
use reifydb_store_column::{
	block::BlockData,
	compress::Compressor,
	native::{ColumnWriter, column_values},
	persist::{BlockHandle, serialize_block},
	session::new_session,
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};
use vortex_array::ArrayRef;
use vortex_session::VortexSession;

fn native(ty: ValueType, values: impl IntoIterator<Item = Value>) -> (FieldType, ArrayRef) {
	let field_type = FieldType::from(ty);
	let mut writer = ColumnWriter::new(&field_type);
	for value in values {
		writer.append_value(value).unwrap();
	}
	(field_type, writer.finish())
}

fn int32s(values: [i32; 4]) -> (FieldType, ArrayRef) {
	native(ValueType::Int32, values.map(Value::Int32))
}

fn load(bytes: &[u8], session: &VortexSession) -> Result<BlockData, ValueError> {
	let fs = MemoryFs::new();
	let path = Path::new("/block.borg");
	let written = fs.create(path, bytes.len() as u64).unwrap().pwrite(0, bytes).unwrap();
	assert_eq!(written, bytes.len(), "the fixture file must hold every byte");
	BlockHandle::open(fs.open(path).unwrap(), session.clone())?.read(None)
}

fn one_chunk_bytes() -> Vec<u8> {
	let session = new_session();
	let (field_type, array) = int32s([1, 5, 2, 9]);
	let column = Compressor::new(session.clone()).compress(ValueType::Int32, field_type, array).unwrap();
	let data = BlockData::new(Arc::new(vec![("a".to_string(), ValueType::Int32, false)]), vec![column]);
	serialize_block(&data, &session).unwrap()
}

fn rejection_code(bytes: &[u8]) -> String {
	match load(bytes, &new_session()) {
		Ok(_) => panic!("a damaged block must be rejected"),
		Err(err) => err.0.code.clone(),
	}
}

#[test]
fn the_prefix_is_magic_version_and_header_length() {
	// A reader keyed on this prefix misreads every stored block if a single prefix byte moves.
	let bytes = one_chunk_bytes();
	assert_eq!(&bytes[0..4], b"BORG");
	assert_eq!(&bytes[4..6], &1u16.to_le_bytes());
	let header_len = u32::from_le_bytes(bytes[6..10].try_into().unwrap()) as usize;
	assert!(header_len + 10 <= bytes.len(), "the header must fit inside the block");
	assert!(load(&bytes, &new_session()).is_ok(), "the untouched block must load");
}

#[test]
fn a_wrong_magic_is_rejected() {
	// Without the magic check any byte string would be decoded as a block.
	let mut bytes = one_chunk_bytes();
	bytes[0] ^= 0xff;
	assert_eq!(rejection_code(&bytes), "COL_019");
}

#[test]
fn an_unknown_version_is_rejected() {
	// A future layout must fail loudly, never be decoded with this version's rules.
	let mut bytes = one_chunk_bytes();
	bytes[4..6].copy_from_slice(&2u16.to_le_bytes());
	assert_eq!(rejection_code(&bytes), "COL_020");
}

#[test]
fn a_truncated_header_is_rejected() {
	// A header cut short must be an error, never a panic on an out-of-bounds slice.
	let bytes = one_chunk_bytes();
	assert_eq!(rejection_code(&bytes[..12]), "COL_019");
}

#[test]
fn a_truncated_data_section_is_rejected() {
	// A chunk running past the end must be an error, never a read of foreign memory.
	let bytes = one_chunk_bytes();
	assert_eq!(rejection_code(&bytes[..bytes.len() - 1]), "COL_019");
}

#[test]
fn garbage_is_rejected_without_panicking() {
	// Random bytes must surface as an error, never abort the process.
	assert!(load(&[0xff; 5], &new_session()).is_err());
}

#[test]
fn a_cut_file_fails_at_open_even_when_the_damaged_column_is_not_read() {
	// Otherwise a cut file reads cleanly whenever a query skips the damaged column.
	let session = new_session();
	let compressor = Compressor::new(session.clone());
	let schema = vec![("a".to_string(), ValueType::Int32, false), ("b".to_string(), ValueType::Int32, false)];
	let (a_type, a) = int32s([1, 5, 2, 9]);
	let (b_type, b) = int32s([3, 4, 6, 7]);
	let columns = vec![
		compressor.compress(ValueType::Int32, a_type, a).unwrap(),
		compressor.compress(ValueType::Int32, b_type, b).unwrap(),
	];
	let bytes = serialize_block(&BlockData::new(Arc::new(schema), columns), &session).unwrap();
	let cut = &bytes[..bytes.len() - 1];
	let fs = MemoryFs::new();
	let path = Path::new("/block.borg");
	fs.create(path, cut.len() as u64).unwrap().pwrite(0, cut).unwrap();
	let code = match BlockHandle::open(fs.open(path).unwrap(), session) {
		Ok(handle) => match handle.read(Some(&["a"])) {
			Ok(_) => panic!("a cut file read cleanly through its undamaged column"),
			Err(err) => panic!("a cut file must fail at open, not at read ({})", err.0.code),
		},
		Err(err) => err.0.code.clone(),
	};
	assert_eq!(code, "COL_019");
}

fn utf8_block_with_invalid_bytes(values: Vec<String>) -> Vec<u8> {
	let session = new_session();
	let (field_type, array) = native(ValueType::Utf8, values.into_iter().map(Value::Utf8));
	let column = Compressor::new(session.clone()).compress(ValueType::Utf8, field_type, array).unwrap();
	let data = BlockData::new(Arc::new(vec![("s".to_string(), ValueType::Utf8, false)]), vec![column]);
	let mut bytes = serialize_block(&data, &session).unwrap();
	let at = bytes
		.windows(2)
		.position(|pair| pair == "\u{e9}".as_bytes())
		.expect("the block stores the raw utf8 bytes");
	bytes[at..at + 2].copy_from_slice(&[0xff, 0xfe]);
	bytes
}

#[test]
fn a_utf8_column_whose_stored_bytes_are_not_utf8_fails_to_read() {
	// Vortex trusts a utf8 dtype and exports unchecked, so bad bytes on disk would become strings that are not
	// utf8.
	let plain = vec!["ok".to_string(), "caf\u{e9}".to_string()];
	let repeated = (0..2000).map(|i| format!("caf\u{e9} number {}", i % 7)).collect();
	let distinct = (0..2000).map(|i| format!("row \u{e9}t\u{e9} {i} {}", "x".repeat(i % 13))).collect();
	for (label, values) in [("plain", plain), ("repeated", repeated), ("distinct", distinct)] {
		let session = new_session();
		let code = match load(&utf8_block_with_invalid_bytes(values), &session) {
			Err(err) => err.0.code.clone(),
			Ok(data) => {
				let column = &data.columns[0];
				let read = column
					.chunks
					.iter()
					.map(|chunk| column_values(chunk, &column.field_type, &session))
					.find_map(Result::err);
				read.unwrap_or_else(|| panic!("{label}: a utf8 column holding 0xff 0xfe was read back"))
					.0
					.code
			}
		};
		assert_eq!(code, "COL_019", "{label}");
	}
}
