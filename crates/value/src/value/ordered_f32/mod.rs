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
	util::float_format::format_f32,
};

#[repr(transparent)]
#[derive(Debug, Copy, Clone, Default)]
pub struct OrderedF32(f32);

impl Serialize for OrderedF32 {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.serialize_f32(self.0)
	}
}

impl<'de> Deserialize<'de> for OrderedF32 {
	fn deserialize<D>(deserializer: D) -> Result<OrderedF32, D::Error>
	where
		D: Deserializer<'de>,
	{
		struct F32Visitor;

		impl Visitor<'_> for F32Visitor {
			type Value = OrderedF32;

			fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
				formatter.write_str("a 32-bit floating point number")
			}

			fn visit_f32<E>(self, value: f32) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				OrderedF32::try_from(value)
					.map_err(|e| E::custom(format_args!("OrderedF32: {}", e.diagnostic().message)))
			}

			fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				OrderedF32::try_from(value as f32)
					.map_err(|e| E::custom(format_args!("OrderedF32: {}", e.diagnostic().message)))
			}
		}

		deserializer.deserialize_f32(F32Visitor)
	}
}

impl OrderedF32 {
	pub fn value(&self) -> f32 {
		self.0
	}

	pub fn zero() -> OrderedF32 {
		OrderedF32(0.0f32)
	}

	pub fn canonical(f: f32) -> f32 {
		if f.is_nan() {
			f32::NAN
		} else if f == 0.0 {
			0.0
		} else {
			f
		}
	}
}

impl Deref for OrderedF32 {
	type Target = f32;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl Display for OrderedF32 {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.write_str(&format_f32(self.0))
	}
}

impl PartialEq for OrderedF32 {
	fn eq(&self, other: &Self) -> bool {
		self.0.to_bits() == other.0.to_bits()
	}
}

impl Eq for OrderedF32 {}

impl PartialOrd for OrderedF32 {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for OrderedF32 {
	fn cmp(&self, other: &Self) -> Ordering {
		let l = float_to_ordered_u32(self.0);
		let r = float_to_ordered_u32(other.0);
		l.cmp(&r)
	}
}

#[inline]
fn float_to_ordered_u32(f: f32) -> u32 {
	let bits = f.to_bits();
	if bits & 0x80000000 == 0 {
		bits ^ 0x80000000
	} else {
		!bits
	}
}

impl Hash for OrderedF32 {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.0.to_bits().hash(state);
	}
}

impl From<OrderedF32> for f32 {
	fn from(v: OrderedF32) -> Self {
		v.0
	}
}

impl TryFrom<f32> for OrderedF32 {
	type Error = ValueError;

	fn try_from(f: f32) -> Result<Self, Self::Error> {
		if f.is_nan() {
			Err(TypeError::NanNotAllowed.into())
		} else {
			Ok(OrderedF32(Self::canonical(f)))
		}
	}
}

#[cfg(test)]
pub mod tests;
