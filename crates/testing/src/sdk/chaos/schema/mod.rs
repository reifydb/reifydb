// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::hash_map::DefaultHasher,
	fmt::{self, Debug, Formatter},
	hash::{Hash, Hasher},
};

use reifydb_codec::row::shape::RowShape;
use reifydb_value::value::{Value, row_number::RowNumber};

use super::strategy::RowContent;

pub enum KeyStrategy {
	Sequential,

	HashOf(Vec<String>),

	Custom {
		columns: Vec<String>,
		derive: Box<dyn Fn(&RowContent) -> RowNumber + Send + Sync>,
	},
}

impl Debug for KeyStrategy {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			KeyStrategy::Sequential => f.debug_tuple("Sequential").finish(),
			KeyStrategy::HashOf(cols) => f.debug_tuple("HashOf").field(cols).finish(),
			KeyStrategy::Custom {
				columns,
				..
			} => f.debug_struct("Custom").field("columns", columns).finish_non_exhaustive(),
		}
	}
}

impl KeyStrategy {
	pub fn hash_of<I, S>(columns: I) -> Self
	where
		I: IntoIterator<Item = S>,
		S: Into<String>,
	{
		KeyStrategy::HashOf(columns.into_iter().map(Into::into).collect())
	}

	pub fn custom<I, S>(columns: I, derive: impl Fn(&RowContent) -> RowNumber + Send + Sync + 'static) -> Self
	where
		I: IntoIterator<Item = S>,
		S: Into<String>,
	{
		KeyStrategy::Custom {
			columns: columns.into_iter().map(Into::into).collect(),
			derive: Box::new(derive),
		}
	}

	pub(crate) fn deriving_columns(&self) -> &[String] {
		match self {
			KeyStrategy::Sequential => &[],
			KeyStrategy::HashOf(columns) => columns,
			KeyStrategy::Custom {
				columns,
				..
			} => columns,
		}
	}

	pub(crate) fn derive(&self, content: &RowContent, next_sequential: u64) -> RowNumber {
		match self {
			KeyStrategy::Sequential => RowNumber(next_sequential),
			KeyStrategy::HashOf(cols) => {
				let mut hasher = DefaultHasher::new();
				for name in cols {
					match content.get(name) {
						Some(v) => hash_value(v, &mut hasher),
						None => hasher.write_u8(0),
					}
				}

				let h = hasher.finish();
				RowNumber(if h == 0 {
					1
				} else {
					h
				})
			}
			KeyStrategy::Custom {
				derive,
				..
			} => derive(content),
		}
	}
}

fn hash_value<H: Hasher>(v: &Value, hasher: &mut H) {
	match v {
		Value::Bool(b) => {
			hasher.write_u8(1);
			b.hash(hasher);
		}
		Value::Int8(x) => {
			hasher.write_u8(2);
			x.hash(hasher);
		}
		Value::Int16(x) => {
			hasher.write_u8(3);
			x.hash(hasher);
		}
		Value::Int32(x) => {
			hasher.write_u8(4);
			x.hash(hasher);
		}
		Value::Int64(x) => {
			hasher.write_u8(5);
			x.hash(hasher);
		}
		Value::Int128(x) => {
			hasher.write_u8(6);
			x.hash(hasher);
		}
		Value::Uint8(x) => {
			hasher.write_u8(7);
			x.hash(hasher);
		}
		Value::Uint16(x) => {
			hasher.write_u8(8);
			x.hash(hasher);
		}
		Value::Uint32(x) => {
			hasher.write_u8(9);
			x.hash(hasher);
		}
		Value::Uint64(x) => {
			hasher.write_u8(10);
			x.hash(hasher);
		}
		Value::Uint128(x) => {
			hasher.write_u8(11);
			x.hash(hasher);
		}
		Value::Utf8(s) => {
			hasher.write_u8(12);
			s.hash(hasher);
		}
		Value::Float32(of) => {
			hasher.write_u8(13);
			of.hash(hasher);
		}
		Value::Float64(of) => {
			hasher.write_u8(14);
			of.hash(hasher);
		}
		Value::None {
			..
		} => {
			hasher.write_u8(0);
		}

		other => {
			hasher.write_u8(255);
			format!("{:?}", other).hash(hasher);
		}
	}
}

pub struct ChaosSchema {
	pub input_shape: RowShape,
	pub output_shape: RowShape,
	pub key_strategy: KeyStrategy,
	pub output_key_columns: Vec<String>,
	pub time_column: Option<String>,
}

impl ChaosSchema {
	pub(crate) fn validate(&self) -> Result<(), String> {
		for col in &self.output_key_columns {
			if self.output_shape
				.find_field_index(col)
				.and_then(|i| self.output_shape.get_field(i))
				.is_none()
			{
				return Err(col.clone());
			}
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests;
