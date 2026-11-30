// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Ordering,
	fmt,
	fmt::{Display, Formatter},
	hash::{Hash, Hasher},
	ops::Deref,
};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de, de::Visitor};

use crate::{
	error::{TypeError, ValueError},
	util::float_format::format_f64,
};

#[repr(transparent)]
#[derive(Debug, Copy, Clone, Default)]
pub struct OrderedF64(f64);

impl Serialize for OrderedF64 {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.serialize_f64(self.0)
	}
}

impl<'de> Deserialize<'de> for OrderedF64 {
	fn deserialize<D>(deserializer: D) -> Result<OrderedF64, D::Error>
	where
		D: Deserializer<'de>,
	{
		struct F64Visitor;

		impl Visitor<'_> for F64Visitor {
			type Value = OrderedF64;

			fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
				formatter.write_str("a 64-bit floating point number")
			}

			fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				OrderedF64::try_from(value)
					.map_err(|e| E::custom(format_args!("OrderedF64: {}", e.diagnostic().message)))
			}

			fn visit_f32<E>(self, value: f32) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				OrderedF64::try_from(value as f64)
					.map_err(|e| E::custom(format_args!("OrderedF64: {}", e.diagnostic().message)))
			}
		}

		deserializer.deserialize_f64(F64Visitor)
	}
}

impl OrderedF64 {
	pub fn value(&self) -> f64 {
		self.0
	}

	pub fn zero() -> OrderedF64 {
		OrderedF64(0.0f64)
	}

	pub fn canonical(f: f64) -> f64 {
		if f.is_nan() {
			f64::NAN
		} else if f == 0.0 {
			0.0
		} else {
			f
		}
	}
}

impl Deref for OrderedF64 {
	type Target = f64;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl Display for OrderedF64 {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.write_str(&format_f64(self.0))
	}
}

impl PartialEq for OrderedF64 {
	fn eq(&self, other: &Self) -> bool {
		self.0.to_bits() == other.0.to_bits()
	}
}

impl Eq for OrderedF64 {}

impl PartialOrd for OrderedF64 {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for OrderedF64 {
	fn cmp(&self, other: &Self) -> Ordering {
		let l = float_to_ordered_u64(self.0);
		let r = float_to_ordered_u64(other.0);
		l.cmp(&r)
	}
}

#[inline]
fn float_to_ordered_u64(f: f64) -> u64 {
	let bits = f.to_bits();
	if bits & 0x8000000000000000 == 0 {
		bits ^ 0x8000000000000000
	} else {
		!bits
	}
}

impl Hash for OrderedF64 {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.0.to_bits().hash(state);
	}
}

impl From<OrderedF64> for f64 {
	fn from(v: OrderedF64) -> Self {
		v.0
	}
}

impl TryFrom<f64> for OrderedF64 {
	type Error = ValueError;

	fn try_from(f: f64) -> Result<Self, Self::Error> {
		if f.is_nan() {
			Err(TypeError::NanNotAllowed.into())
		} else {
			Ok(OrderedF64(Self::canonical(f)))
		}
	}
}

#[cfg(test)]
#[allow(clippy::approx_constant)]
pub mod tests;
