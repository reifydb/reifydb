// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_value::value::value_type::ValueType;

use crate::{
	describe::{
		error::{DescribeError, DescribedDocument},
		read::source::Source,
	},
	document::Document,
};

const COLUMN_TYPES: [ValueType; 23] = [
	ValueType::Bool,
	ValueType::Float32,
	ValueType::Float64,
	ValueType::Int8,
	ValueType::Int16,
	ValueType::Int32,
	ValueType::Int64,
	ValueType::Int128,
	ValueType::Uint8,
	ValueType::Uint16,
	ValueType::Uint32,
	ValueType::Uint64,
	ValueType::Uint128,
	ValueType::Utf8,
	ValueType::Date,
	ValueType::DateTime,
	ValueType::Time,
	ValueType::Duration,
	ValueType::Uuid4,
	ValueType::Uuid7,
	ValueType::IdentityId,
	ValueType::Blob,
	ValueType::DECIMAL,
];

const STANDARD_ALIASES: [(&str, ValueType); 5] = [
	("Int", ValueType::Int32),
	("Float", ValueType::Float64),
	("String", ValueType::Utf8),
	("Boolean", ValueType::Bool),
	("ID", ValueType::Utf8),
];

#[derive(Debug)]
pub(crate) struct ColumnTypes {
	by_name: HashMap<String, ValueType>,
}

impl ColumnTypes {
	pub(crate) fn read(document: &Document, types: Option<&Document>) -> Result<Self, DescribeError> {
		let own = COLUMN_TYPES.map(|ty| (ty.to_string(), ty)).into_iter().collect::<HashMap<_, _>>();
		let mut by_name = own.clone();
		by_name.extend(STANDARD_ALIASES.map(|(name, ty)| (name.to_string(), ty)));
		let service = types.map(|types| Source::new(types, DescribedDocument::Types));
		for source in service.into_iter().chain([Source::new(document, DescribedDocument::File)]) {
			for ty in source.scalars()? {
				let (name, value) = source.alias(ty, &own)?;
				if by_name.insert(name.to_string(), value).is_some() {
					return Err(source.repeated_type(&ty.name));
				}
			}
		}
		Ok(Self {
			by_name,
		})
	}

	pub(crate) fn find(&self, name: &str) -> Option<&ValueType> {
		self.by_name.get(name)
	}
}
