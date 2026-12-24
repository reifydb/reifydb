// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use smallvec::SmallVec;

use crate::key::typed::{
	BoundedKey, DenseKey,
	direction::{Asc, Desc, Direction, KeyScalar},
};

pub type KeyValues = SmallVec<[KeyValue; 4]>;

pub trait KeyLayout: BoundedKey + DenseKey {
	const COLUMNS: &'static [KeyColumn];

	fn key_values(&self) -> KeyValues;

	fn from_key_values(values: &[KeyValue]) -> Option<Self>
	where
		Self: Sized;

	fn high() -> Self
	where
		Self: Sized;
}

impl KeyLayout for () {
	const COLUMNS: &'static [KeyColumn] = &[];

	fn key_values(&self) -> KeyValues {
		KeyValues::new()
	}

	fn from_key_values(values: &[KeyValue]) -> Option<Self> {
		values.is_empty().then_some(())
	}

	fn high() -> Self {}
}

impl<T: KeyScalar> KeyLayout for Asc<T> {
	const COLUMNS: &'static [KeyColumn] = &[KeyColumn {
		name: "value",
		ty: T::COLUMN_TYPE,
		direction: Direction::Asc,
	}];

	fn key_values(&self) -> KeyValues {
		KeyValues::from_iter([self.0.to_key_value()])
	}

	fn from_key_values(values: &[KeyValue]) -> Option<Self> {
		match values {
			[value] => T::from_key_value(value.clone()).map(Asc),
			_ => None,
		}
	}

	fn high() -> Self {
		Asc(T::MAX)
	}
}

impl<T: KeyScalar> KeyLayout for Desc<T> {
	const COLUMNS: &'static [KeyColumn] = &[KeyColumn {
		name: "value",
		ty: T::COLUMN_TYPE,
		direction: Direction::Desc,
	}];

	fn key_values(&self) -> KeyValues {
		KeyValues::from_iter([self.0.to_key_value()])
	}

	fn from_key_values(values: &[KeyValue]) -> Option<Self> {
		match values {
			[value] => T::from_key_value(value.clone()).map(Desc),
			_ => None,
		}
	}

	fn high() -> Self {
		Desc(T::MIN)
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct KeyColumn {
	pub name: &'static str,
	pub ty: KeyColumnType,
	pub direction: Direction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KeyColumnType {
	U8,
	U64,
	Blob16,
	Blob24,
	Bytes,
	Tail,
}

impl KeyColumnType {
	pub const fn width(self) -> usize {
		match self {
			Self::U8 => 1,
			Self::U64 => 8,
			KeyColumnType::Blob16 => 16,
			KeyColumnType::Blob24 => 24,
			KeyColumnType::Bytes => 0,
			KeyColumnType::Tail => 0,
		}
	}

	pub const fn is_variable(self) -> bool {
		matches!(self, KeyColumnType::Bytes | KeyColumnType::Tail)
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LayoutFault {
	VariableDescending,
	TailNotLast,
	TailInKeyspace,
}

impl KeyColumn {
	pub const fn layout_fault(columns: &[KeyColumn]) -> Option<LayoutFault> {
		let mut index = 0;
		while index < columns.len() {
			let column = columns[index];
			if column.ty.is_variable() {
				if matches!(column.direction, Direction::Desc) {
					return Some(LayoutFault::VariableDescending);
				}
			}
			if matches!(column.ty, KeyColumnType::Tail) && index + 1 < columns.len() {
				return Some(LayoutFault::TailNotLast);
			}
			index += 1;
		}
		None
	}

	pub const fn assert_layout(columns: &[KeyColumn]) {
		match Self::layout_fault(columns) {
			None => {}
			Some(LayoutFault::VariableDescending) => {
				panic!("a variable width key column must be ascending")
			}
			Some(LayoutFault::TailNotLast) => panic!("a tail key column must be the last column"),
			Some(LayoutFault::TailInKeyspace) => panic!("a keyspace cannot hold a tail key column"),
		}
	}

	pub const fn keyspace_layout_fault(columns: &[KeyColumn]) -> Option<LayoutFault> {
		if let Some(fault) = Self::layout_fault(columns) {
			return Some(fault);
		}
		let mut index = 0;
		while index < columns.len() {
			if matches!(columns[index].ty, KeyColumnType::Tail) {
				return Some(LayoutFault::TailInKeyspace);
			}
			index += 1;
		}
		None
	}

	pub const fn assert_keyspace_layout(columns: &[KeyColumn]) {
		match Self::keyspace_layout_fault(columns) {
			None => {}
			Some(LayoutFault::VariableDescending) => {
				panic!("a variable width key column must be ascending")
			}
			Some(LayoutFault::TailNotLast) => panic!("a tail key column must be the last column"),
			Some(LayoutFault::TailInKeyspace) => panic!("a keyspace cannot hold a tail key column"),
		}
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum KeyValue {
	U8(u8),
	U64(u64),
	Blob16([u8; 16]),
	Blob24([u8; 24]),
	Bytes(Vec<u8>),
	Tail(Vec<u8>),
}

impl KeyValue {
	pub fn column_type(&self) -> KeyColumnType {
		match self {
			Self::U8(_) => KeyColumnType::U8,
			Self::U64(_) => KeyColumnType::U64,
			KeyValue::Blob16(_) => KeyColumnType::Blob16,
			KeyValue::Blob24(_) => KeyColumnType::Blob24,
			KeyValue::Bytes(_) => KeyColumnType::Bytes,
			KeyValue::Tail(_) => KeyColumnType::Tail,
		}
	}
}

#[cfg(test)]
mod tests;
