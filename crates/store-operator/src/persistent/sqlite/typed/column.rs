// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::key::typed::{
	direction::Direction,
	layout::{KeyColumn, KeyColumnType, KeyValue},
};
use rusqlite::{Row, types::Value};

pub(crate) fn primary_key(columns: &[KeyColumn]) -> String {
	match columns.is_empty() {
		true => "\"unit\"".to_string(),
		false => columns.iter().map(|column| format!("\"{}\"", column.name)).collect::<Vec<_>>().join(", "),
	}
}

pub(crate) fn sql_type(ty: KeyColumnType) -> &'static str {
	match ty {
		KeyColumnType::U8 => "INTEGER",
		KeyColumnType::U64 | KeyColumnType::Blob16 | KeyColumnType::Blob24 | KeyColumnType::Bytes => "BLOB",
		KeyColumnType::Tail => panic!("a tail key column never reaches a keyspace table"),
	}
}

fn flip(direction: Direction, byte: u8) -> u8 {
	match direction {
		Direction::Asc => byte,
		Direction::Desc => !byte,
	}
}

fn flipped(direction: Direction, bytes: &[u8]) -> Vec<u8> {
	bytes.iter().map(|byte| flip(direction, *byte)).collect()
}

pub fn to_sql(value: KeyValue, direction: Direction) -> Value {
	match value {
		KeyValue::U8(v) => Value::Integer(i64::from(flip(direction, v))),
		KeyValue::U64(v) => Value::Blob(flipped(direction, &v.to_be_bytes())),
		KeyValue::Blob16(v) => Value::Blob(flipped(direction, &v)),
		KeyValue::Blob24(v) => Value::Blob(flipped(direction, &v)),
		KeyValue::Bytes(v) => {
			assert_eq!(direction, Direction::Asc, "a variable-length key column must be ascending");
			Value::Blob(v)
		}
		KeyValue::Tail(_) => panic!("a tail key column never reaches a keyspace table"),
	}
}

pub fn from_sql(row: &Row<'_>, at: usize, column: &KeyColumn) -> Option<KeyValue> {
	match column.ty {
		KeyColumnType::U8 => row
			.get::<_, i64>(at)
			.ok()
			.and_then(|v| u8::try_from(v).ok())
			.map(|v| KeyValue::U8(flip(column.direction, v))),
		KeyColumnType::U64 => {
			let blob: Vec<u8> = row.get(at).ok()?;
			<[u8; 8]>::try_from(flipped(column.direction, &blob).as_slice())
				.ok()
				.map(|bytes| KeyValue::U64(u64::from_be_bytes(bytes)))
		}
		KeyColumnType::Blob16 => {
			let blob: Vec<u8> = row.get(at).ok()?;
			<[u8; 16]>::try_from(flipped(column.direction, &blob).as_slice()).ok().map(KeyValue::Blob16)
		}
		KeyColumnType::Blob24 => {
			let blob: Vec<u8> = row.get(at).ok()?;
			<[u8; 24]>::try_from(flipped(column.direction, &blob).as_slice()).ok().map(KeyValue::Blob24)
		}
		KeyColumnType::Bytes => row.get::<_, Vec<u8>>(at).ok().map(KeyValue::Bytes),
		KeyColumnType::Tail => panic!("a tail key column never reaches a keyspace table"),
	}
}
