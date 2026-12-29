// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
};

use crate::value::value_type::{ValueType, scalar::ScalarType};

impl Display for ValueType {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			ValueType::Bool => f.write_str("Bool"),
			ValueType::Float32 => f.write_str("Float32"),
			ValueType::Float64 => f.write_str("Float64"),
			ValueType::Int8 => f.write_str("Int8"),
			ValueType::Int16 => f.write_str("Int16"),
			ValueType::Int32 => f.write_str("Int32"),
			ValueType::Int64 => f.write_str("Int64"),
			ValueType::Int128 => f.write_str("Int128"),
			ValueType::Utf8 => f.write_str("Utf8"),
			ValueType::Enum(name) => write!(f, "Enum({})", name.as_str()),
			ValueType::Uint8 => f.write_str("Uint8"),
			ValueType::Uint16 => f.write_str("Uint16"),
			ValueType::Uint32 => f.write_str("Uint32"),
			ValueType::Uint64 => f.write_str("Uint64"),
			ValueType::Uint128 => f.write_str("Uint128"),
			ValueType::Date => f.write_str("Date"),
			ValueType::DateTime => f.write_str("DateTime"),
			ValueType::Time => f.write_str("Time"),
			ValueType::Duration => f.write_str("Duration"),
			ValueType::IdentityId => f.write_str("IdentityId"),
			ValueType::Uuid4 => f.write_str("Uuid4"),
			ValueType::Uuid7 => f.write_str("Uuid7"),
			ValueType::Blob => f.write_str("Blob"),
			ValueType::Decimal {
				..
			} if *self == ValueType::DECIMAL => f.write_str("Decimal"),
			ValueType::Decimal {
				precision,
				scale,
			} => write!(f, "Decimal({precision}, {scale})"),
			ValueType::Any => f.write_str("Any"),
			ValueType::DictionaryId(decoded) => write!(f, "DictionaryId({})", decoded),
			ValueType::List(element) => write!(f, "List({})", **element),
			ValueType::Record(fields) => {
				f.write_str("Record(")?;
				for (i, (name, ty)) in fields.iter().enumerate() {
					if i > 0 {
						f.write_str(", ")?;
					}
					write!(f, "{}: {}", name, ty)?;
				}
				f.write_str(")")
			}
			ValueType::Tuple(types) => {
				f.write_str("Tuple(")?;
				for (i, ty) in types.iter().enumerate() {
					if i > 0 {
						f.write_str(", ")?;
					}
					write!(f, "{}", ty)?;
				}
				f.write_str(")")
			}
			ValueType::Digest {
				inner,
				accuracy,
			} => {
				let inner = inner.map_or(ValueType::Any, ScalarType::value_type);
				let whole = accuracy / 1_000_000;
				let fraction = accuracy % 1_000_000;
				if fraction == 0 {
					write!(f, "Digest({inner}, {whole})")
				} else {
					let fraction = format!("{fraction:06}");
					write!(f, "Digest({inner}, {whole}.{})", fraction.trim_end_matches('0'))
				}
			}
		}
	}
}
