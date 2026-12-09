// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{path::Path, sync::Arc};

use reifydb_runtime::io::fs::{Create, Open, Pwrite, memory::MemoryFs};
use reifydb_store_column::{
	block::BlockData,
	compress::Compressor,
	native::{ColumnWriter, column_values, with_nullable},
	persist::{BlockHandle, serialize_block},
	session::new_session,
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		value_type::{ValueType, field::FieldType},
	},
};
use vortex_array::ArrayRef;
use vortex_session::VortexSession;

fn load(bytes: &[u8], session: &VortexSession) -> Result<BlockData, ValueError> {
	let fs = MemoryFs::new();
	let path = Path::new("/block.borg");
	let written = fs.create(path, bytes.len() as u64).unwrap().pwrite(0, bytes).unwrap();
	assert_eq!(written, bytes.len(), "the fixture file must hold every byte");
	BlockHandle::open(fs.open(path).unwrap(), session.clone())?.read(None)
}

fn column_of(field_type: &FieldType, values: &[Value]) -> ArrayRef {
	let mut writer = ColumnWriter::new(field_type);
	for value in values {
		writer.append_value(value.clone()).unwrap();
	}
	writer.append_value(Value::none_of(ValueType::DateTime)).unwrap();
	writer.finish()
}

fn reloaded(ty: &ValueType, field_type: &FieldType, column: ArrayRef) -> Result<BlockData, String> {
	let chunks = Compressor::new(new_session())
		.compress(ty.clone(), field_type.clone(), column)
		.map_err(|e| format!("compress: {e}"))?;
	let data = BlockData::new(Arc::new(vec![("c".to_string(), ty.clone(), true)]), vec![chunks]);
	let bytes = serialize_block(&data, &new_session()).map_err(|e| format!("persist: {e}"))?;
	load(&bytes, &new_session()).map_err(|e| format!("load: {e}"))
}

#[test]
fn a_column_of_only_the_minimum_datetime_compresses_bounds_and_filters() {
	// A Vortex timestamp scalar at i64::MIN nanos panics, so a constant MIN column must never become one.
	let values = vec![Value::DateTime(DateTime::MIN); 200];
	let field_type = with_nullable(FieldType::from(ValueType::DateTime), true);
	let column = column_of(&field_type, &values);
	let data = reloaded(&ValueType::DateTime, &field_type, column).unwrap();
	let session = new_session();
	let chunks = &data.columns[0];
	let rows: Vec<Value> = chunks
		.chunks
		.iter()
		.flat_map(|chunk| column_values(chunk, &chunks.field_type, &session).unwrap())
		.collect();
	assert_eq!(rows, [values, vec![Value::none_of(ValueType::DateTime)]].concat());
}
