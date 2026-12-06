// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
};

use crate::value::value_type::ValueType;

impl Display for ValueType {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			ValueType::Boolean => f.write_str("Boolean"),
			ValueType::Float4 => f.write_str("Float4"),
			ValueType::Float64 => f.write_str("Float64"),
			ValueType::Int1 => f.write_str("Int1"),
			ValueType::Int2 => f.write_str("Int2"),
			ValueType::Int4 => f.write_str("Int4"),
			ValueType::Int64 => f.write_str("Int64"),
			ValueType::Int128 => f.write_str("Int128"),
			ValueType::Utf8 => f.write_str("Utf8"),
			ValueType::Enum(name) => write!(f, "Enum({name})"),
			ValueType::Uint1 => f.write_str("Uint1"),
			ValueType::Uint2 => f.write_str("Uint2"),
			ValueType::Uint4 => f.write_str("Uint4"),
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
			ValueType::Option(inner) => write!(f, "Option({inner})"),
			ValueType::Any => f.write_str("Any"),
			ValueType::DictionaryId => f.write_str("DictionaryId"),
			ValueType::List(inner) => write!(f, "List({inner})"),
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
