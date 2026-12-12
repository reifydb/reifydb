// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, hash, mem};

use crate::value::Value;

impl PartialEq for Value {
	fn eq(&self, other: &Self) -> bool {
		match (self, other) {
			(
				Value::None {
					inner: l,
				},
				Value::None {
					inner: r,
				},
			) => l == r,
			(Value::Bool(l), Value::Bool(r)) => l == r,
			(Value::Float32(l), Value::Float32(r)) => l == r,
			(Value::Float64(l), Value::Float64(r)) => l == r,
			(Value::Int8(l), Value::Int8(r)) => l == r,
			(Value::Int16(l), Value::Int16(r)) => l == r,
			(Value::Int32(l), Value::Int32(r)) => l == r,
			(Value::Int64(l), Value::Int64(r)) => l == r,
			(Value::Int128(l), Value::Int128(r)) => l == r,
			(Value::Utf8(l), Value::Utf8(r)) => l == r,
			(Value::Uint8(l), Value::Uint8(r)) => l == r,
			(Value::Uint16(l), Value::Uint16(r)) => l == r,
			(Value::Uint32(l), Value::Uint32(r)) => l == r,
			(Value::Uint64(l), Value::Uint64(r)) => l == r,
			(Value::Uint128(l), Value::Uint128(r)) => l == r,
			(Value::Date(l), Value::Date(r)) => l == r,
			(Value::DateTime(l), Value::DateTime(r)) => l == r,
			(Value::Time(l), Value::Time(r)) => l == r,
			(Value::Duration(l), Value::Duration(r)) => l == r,
			(Value::IdentityId(l), Value::IdentityId(r)) => l == r,
			(Value::Uuid4(l), Value::Uuid4(r)) => l == r,
			(Value::Uuid7(l), Value::Uuid7(r)) => l == r,
			(Value::Blob(l), Value::Blob(r)) => l == r,
			(Value::Decimal(l), Value::Decimal(r)) => l == r,
			(Value::Any(l), Value::Any(r)) => l == r,
			(Value::DictionaryId(l, _), Value::DictionaryId(r, _)) => l == r,
			(Value::Type(l), Value::Type(r)) => l == r,
			(Value::List(l, _), Value::List(r, _)) => l == r,
			(Value::Record(l, _), Value::Record(r, _)) => l == r,
			(Value::Tuple(l, _), Value::Tuple(r, _)) => l == r,
			(Value::Digest(l), Value::Digest(r)) => l == r,
			(Value::Enum(l, _), Value::Enum(r, _)) => l == r,
			_ => false,
		}
	}
}

impl Eq for Value {}

impl hash::Hash for Value {
	fn hash<H: hash::Hasher>(&self, state: &mut H) {
		mem::discriminant(self).hash(state);
		match self {
			Value::None {
				inner,
			} => inner.hash(state),
			Value::Bool(v) => v.hash(state),
			Value::Float32(v) => v.hash(state),
			Value::Float64(v) => v.hash(state),
			Value::Int8(v) => v.hash(state),
			Value::Int16(v) => v.hash(state),
			Value::Int32(v) => v.hash(state),
			Value::Int64(v) => v.hash(state),
			Value::Int128(v) => v.hash(state),
			Value::Utf8(v) => v.hash(state),
			Value::Uint8(v) => v.hash(state),
			Value::Uint16(v) => v.hash(state),
			Value::Uint32(v) => v.hash(state),
			Value::Uint64(v) => v.hash(state),
			Value::Uint128(v) => v.hash(state),
			Value::Date(v) => v.hash(state),
			Value::DateTime(v) => v.hash(state),
			Value::Time(v) => v.hash(state),
			Value::Duration(v) => v.hash(state),
			Value::IdentityId(v) => v.hash(state),
			Value::Uuid4(v) => v.hash(state),
			Value::Uuid7(v) => v.hash(state),
			Value::Blob(v) => v.hash(state),
			Value::Decimal(v) => v.hash(state),
			Value::Any(v) => v.hash(state),
			Value::DictionaryId(v, _) => v.hash(state),
			Value::Type(v) => v.hash(state),
			Value::List(v, _) => v.hash(state),
			Value::Record(fields, _) => {
				for (k, v) in fields {
					k.hash(state);
					v.hash(state);
				}
			}
			Value::Tuple(v, _) => v.hash(state),
			Value::Digest(v) => v.hash(state),
			Value::Enum(v, _) => v.hash(state),
		}
	}
}

impl PartialOrd for Value {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for Value {
	fn cmp(&self, other: &Self) -> Ordering {
		match (self, other) {
			(
				Value::None {
					inner: l,
				},
				Value::None {
					inner: r,
				},
			) => l.cmp(r),
			(
				Value::None {
					..
				},
				_,
			) => Ordering::Greater,
			(
				_,
				Value::None {
					..
				},
			) => Ordering::Less,
			(Value::Bool(l), Value::Bool(r)) => l.cmp(r),
			(Value::Float32(l), Value::Float32(r)) => l.cmp(r),
			(Value::Float64(l), Value::Float64(r)) => l.cmp(r),
			(Value::Int8(l), Value::Int8(r)) => l.cmp(r),
			(Value::Int16(l), Value::Int16(r)) => l.cmp(r),
			(Value::Int32(l), Value::Int32(r)) => l.cmp(r),
			(Value::Int64(l), Value::Int64(r)) => l.cmp(r),
			(Value::Int128(l), Value::Int128(r)) => l.cmp(r),
			(Value::Utf8(l), Value::Utf8(r)) => l.cmp(r),
			(Value::Uint8(l), Value::Uint8(r)) => l.cmp(r),
			(Value::Uint16(l), Value::Uint16(r)) => l.cmp(r),
			(Value::Uint32(l), Value::Uint32(r)) => l.cmp(r),
			(Value::Uint64(l), Value::Uint64(r)) => l.cmp(r),
			(Value::Uint128(l), Value::Uint128(r)) => l.cmp(r),
			(Value::Date(l), Value::Date(r)) => l.cmp(r),
			(Value::DateTime(l), Value::DateTime(r)) => l.cmp(r),
			(Value::Time(l), Value::Time(r)) => l.cmp(r),
			(Value::Duration(l), Value::Duration(r)) => l.cmp(r),
			(Value::IdentityId(l), Value::IdentityId(r)) => l.cmp(r),
			(Value::Uuid4(l), Value::Uuid4(r)) => l.cmp(r),
			(Value::Uuid7(l), Value::Uuid7(r)) => l.cmp(r),
			(Value::Blob(l), Value::Blob(r)) => l.cmp(r),
			(Value::Decimal(l), Value::Decimal(r)) => l.cmp(r),
			(Value::DictionaryId(l, _), Value::DictionaryId(r, _)) => {
				l.to_u128().cmp(&r.to_u128()).then_with(|| l.cmp(r))
			}
			(Value::Type(l), Value::Type(r)) => l.cmp(r),
			(Value::List(_, _), Value::List(_, _)) => unreachable!("List values are not orderable"),
			(Value::Record(_, _), Value::Record(_, _)) => unreachable!("Record values are not orderable"),
			(Value::Tuple(_, _), Value::Tuple(_, _)) => unreachable!("Tuple values are not orderable"),
			(Value::Any(_), Value::Any(_)) => unreachable!("Any values are not orderable"),
			(Value::Digest(l), Value::Digest(r)) => l.encode().cmp(&r.encode()),
			(Value::Enum(l, _), Value::Enum(r, _)) => l.cmp(r),
			_ => unimplemented!(),
		}
	}
}
