// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use accuracy_ppm::AccuracyPpm;
use libm::{ceil, log, pow};

use crate::{
	error::{TypeError, ValueError},
	value::{Value, duration::Duration, value_type::ValueType},
};

pub mod accuracy_ppm;
mod encoding;
pub mod literal;

const INNER_TAGS: [(u8, ValueType); 13] = [
	(2, ValueType::Float32),
	(3, ValueType::Float64),
	(4, ValueType::Int8),
	(5, ValueType::Int16),
	(6, ValueType::Int32),
	(7, ValueType::Int64),
	(8, ValueType::Int128),
	(10, ValueType::Uint8),
	(11, ValueType::Uint16),
	(12, ValueType::Uint32),
	(13, ValueType::Uint64),
	(14, ValueType::Uint128),
	(18, ValueType::Duration),
];

#[derive(Debug, thiserror::Error)]
pub enum DigestError {
	#[error("digest does not support {inner} input")]
	UnsupportedInnerType {
		inner: ValueType,
	},

	#[error("digest accuracy must be between 0.001 and 0.1")]
	AccuracyOutOfRange,

	#[error("digest of {expected} cannot take none")]
	NoneValue {
		expected: ValueType,
	},

	#[error("digest of {expected} cannot take a {actual} value")]
	InputTypeMismatch {
		expected: ValueType,
		actual: ValueType,
	},

	#[error("digest input cannot have a month part")]
	DurationMonthPart,

	#[error(transparent)]
	DurationConversion(#[from] Box<TypeError>),

	#[error(
		"cannot merge digest({left_inner}, {left_accuracy} ppm) with digest({right_inner}, {right_accuracy} ppm)"
	)]
	MergeMismatch {
		left_inner: ValueType,
		left_accuracy: u32,
		right_inner: ValueType,
		right_accuracy: u32,
	},

	#[error("digest encoding version {version} is unknown")]
	UnknownVersion {
		version: u64,
	},

	#[error("digest encoding ends early")]
	Truncated,

	#[error("digest encoding has {remaining} trailing bytes")]
	TrailingBytes {
		remaining: usize,
	},

	#[error("digest encoding has a varint that is not minimal")]
	NonMinimalVarint,

	#[error("digest encoding has a varint above u64")]
	VarintOverflow,

	#[error("digest encoding has unknown inner type tag {tag}")]
	UnknownInnerTag {
		tag: u64,
	},

	#[error("digest encoding has a bucket index outside i32")]
	BucketIndexOutOfRange,

	#[error("digest encoding repeats bucket index {index}")]
	RepeatedBucketIndex {
		index: i32,
	},

	#[error("digest encoding has a zero count at bucket {index}")]
	ZeroBucketCount {
		index: i32,
	},

	#[error("digest encoding counts overflow u64")]
	CountOverflow,

	#[error("digest of duration cannot hold infinity")]
	NonFiniteDuration,

	#[error("accuracy must be a number")]
	AccuracyNotANumber,

	#[error("accuracy must be a whole number of parts per million")]
	AccuracyNotWholePpm,

	#[error(transparent)]
	PercentileNotANumber(ValueError),

	#[error("p must be between 0 and 1")]
	PercentileOutOfRange,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Digest {
	inner: ValueType,
	accuracy: u32,
	value_type: ValueType,
	negative: BTreeMap<i32, u64>,
	zero: u64,
	positive: BTreeMap<i32, u64>,
	negative_infinity: u64,
	positive_infinity: u64,
}

enum Slot {
	NegativeInfinity,
	Negative(i32),
	Zero,
	Positive(i32),
	PositiveInfinity,
}

impl Digest {
	pub fn new(inner: ValueType, accuracy: u32) -> Result<Self, DigestError> {
		if inner_tag(&inner).is_none() {
			return Err(DigestError::UnsupportedInnerType {
				inner,
			});
		}
		if !(AccuracyPpm::MIN.ppm()..=AccuracyPpm::MAX.ppm()).contains(&accuracy) {
			return Err(DigestError::AccuracyOutOfRange);
		}
		Ok(Self {
			value_type: ValueType::digest(inner.clone(), accuracy),
			inner,
			accuracy,
			negative: BTreeMap::new(),
			zero: 0,
			positive: BTreeMap::new(),
			negative_infinity: 0,
			positive_infinity: 0,
		})
	}

	pub fn inner(&self) -> &ValueType {
		&self.inner
	}

	pub fn accuracy(&self) -> u32 {
		self.accuracy
	}

	pub fn value_type(&self) -> ValueType {
		self.value_type.clone()
	}

	pub fn count(&self) -> u64 {
		self.checked_count().expect("digest count overflows u64")
	}

	pub fn bucket_count(&self) -> usize {
		self.negative.len() + self.positive.len()
	}

	pub fn add_value(&mut self, value: &Value) -> Result<(), DigestError> {
		let value = self.input(value)?;
		self.add(value);
		Ok(())
	}

	pub fn remove_value(&mut self, value: &Value) -> Result<(), DigestError> {
		let value = self.input(value)?;
		self.remove(value);
		Ok(())
	}

	pub fn merge(&mut self, other: &Digest) -> Result<(), DigestError> {
		self.check_compatible(other)?;
		increment(&mut self.negative_infinity, other.negative_infinity, "-inf count");
		increment(&mut self.zero, other.zero, "zero count");
		increment(&mut self.positive_infinity, other.positive_infinity, "+inf count");
		for (&index, &count) in &other.negative {
			add_to_store(&mut self.negative, "negative", index, count);
		}
		for (&index, &count) in &other.positive {
			add_to_store(&mut self.positive, "positive", index, count);
		}
		Ok(())
	}

	pub fn unmerge(&mut self, other: &Digest) -> Result<(), DigestError> {
		self.check_compatible(other)?;
		decrement(&mut self.negative_infinity, other.negative_infinity, "-inf count");
		decrement(&mut self.zero, other.zero, "zero count");
		decrement(&mut self.positive_infinity, other.positive_infinity, "+inf count");
		for (&index, &count) in &other.negative {
			remove_from_store(&mut self.negative, "negative", index, count);
		}
		for (&index, &count) in &other.positive {
			remove_from_store(&mut self.positive, "positive", index, count);
		}
		Ok(())
	}

	pub fn percentile(&self, p: f64) -> Option<f64> {
		assert!((0.0..=1.0).contains(&p), "digest percentile p {p} is outside 0 to 1");
		let n = self.count();
		if n == 0 {
			return None;
		}
		let rank = ((p * n as f64).ceil() as u64).clamp(1, n);
		let mut seen = 0u64;
		let mut reached = |count: u64| {
			seen += count;
			seen >= rank
		};
		if reached(self.negative_infinity) {
			return Some(f64::NEG_INFINITY);
		}
		for (&index, &count) in self.negative.iter().rev() {
			if reached(count) {
				return Some(-self.representative(index));
			}
		}
		if reached(self.zero) {
			return Some(0.0);
		}
		for (&index, &count) in &self.positive {
			if reached(count) {
				return Some(self.representative(index));
			}
		}
		assert!(reached(self.positive_infinity), "digest rank {rank} is past count {n}");
		Some(f64::INFINITY)
	}

	pub fn percentile_value(&self, p: f64) -> Result<Value, DigestError> {
		let is_duration = self.inner == ValueType::Duration;
		match (self.percentile(p), is_duration) {
			(None, true) => Ok(Value::none_of(ValueType::Duration)),
			(None, false) => Ok(Value::none_of(ValueType::Float64)),
			(Some(value), true) => Ok(Value::Duration(Duration::from_nanoseconds(value.round() as i64)?)),
			(Some(value), false) => Ok(Value::float64(value)),
		}
	}

	fn checked_count(&self) -> Option<u64> {
		[self.negative_infinity, self.zero, self.positive_infinity]
			.into_iter()
			.chain(self.negative.values().copied())
			.chain(self.positive.values().copied())
			.try_fold(0u64, |total, count| total.checked_add(count))
	}

	fn check_compatible(&self, other: &Digest) -> Result<(), DigestError> {
		if self.inner != other.inner || self.accuracy != other.accuracy {
			return Err(DigestError::MergeMismatch {
				left_inner: self.inner.clone(),
				left_accuracy: self.accuracy,
				right_inner: other.inner.clone(),
				right_accuracy: other.accuracy,
			});
		}
		Ok(())
	}

	fn input(&self, value: &Value) -> Result<f64, DigestError> {
		if value.is_none() {
			return Err(DigestError::NoneValue {
				expected: self.inner.clone(),
			});
		}
		match (&self.inner, value) {
			(ValueType::Float32, Value::Float32(v)) => Ok(f64::from(v.value())),
			(ValueType::Float64, Value::Float64(v)) => Ok(v.value()),
			(ValueType::Int8, Value::Int8(v)) => Ok(f64::from(*v)),
			(ValueType::Int16, Value::Int16(v)) => Ok(f64::from(*v)),
			(ValueType::Int32, Value::Int32(v)) => Ok(f64::from(*v)),
			(ValueType::Int64, Value::Int64(v)) => Ok(*v as f64),
			(ValueType::Int128, Value::Int128(v)) => Ok(*v as f64),
			(ValueType::Uint8, Value::Uint8(v)) => Ok(f64::from(*v)),
			(ValueType::Uint16, Value::Uint16(v)) => Ok(f64::from(*v)),
			(ValueType::Uint32, Value::Uint32(v)) => Ok(f64::from(*v)),
			(ValueType::Uint64, Value::Uint64(v)) => Ok(*v as f64),
			(ValueType::Uint128, Value::Uint128(v)) => Ok(*v as f64),
			(ValueType::Duration, Value::Duration(v)) if v.get_months() != 0 => {
				Err(DigestError::DurationMonthPart)
			}
			(ValueType::Duration, Value::Duration(v)) => Ok(v.as_nanos()? as f64),
			_ => Err(DigestError::InputTypeMismatch {
				expected: self.inner.clone(),
				actual: value.get_type(),
			}),
		}
	}

	fn add(&mut self, value: f64) {
		match self.slot(value) {
			Slot::NegativeInfinity => increment(&mut self.negative_infinity, 1, "-inf count"),
			Slot::Negative(index) => add_to_store(&mut self.negative, "negative", index, 1),
			Slot::Zero => increment(&mut self.zero, 1, "zero count"),
			Slot::Positive(index) => add_to_store(&mut self.positive, "positive", index, 1),
			Slot::PositiveInfinity => increment(&mut self.positive_infinity, 1, "+inf count"),
		}
	}

	fn remove(&mut self, value: f64) {
		match self.slot(value) {
			Slot::NegativeInfinity => decrement(&mut self.negative_infinity, 1, "-inf count"),
			Slot::Negative(index) => remove_from_store(&mut self.negative, "negative", index, 1),
			Slot::Zero => decrement(&mut self.zero, 1, "zero count"),
			Slot::Positive(index) => remove_from_store(&mut self.positive, "positive", index, 1),
			Slot::PositiveInfinity => decrement(&mut self.positive_infinity, 1, "+inf count"),
		}
	}

	fn slot(&self, value: f64) -> Slot {
		assert!(!value.is_nan(), "digest input is NaN");
		if value == f64::INFINITY {
			Slot::PositiveInfinity
		} else if value == f64::NEG_INFINITY {
			Slot::NegativeInfinity
		} else if value == 0.0 {
			Slot::Zero
		} else if value > 0.0 {
			Slot::Positive(self.index(value))
		} else {
			Slot::Negative(self.index(-value))
		}
	}

	fn index(&self, magnitude: f64) -> i32 {
		ceil(log(magnitude) / log(gamma(self.accuracy))) as i32
	}

	fn representative(&self, index: i32) -> f64 {
		let gamma = gamma(self.accuracy);
		(pow(gamma, f64::from(index) - 1.0) * (2.0 * gamma / (gamma + 1.0))).min(f64::MAX)
	}
}

fn gamma(accuracy: u32) -> f64 {
	let accuracy = f64::from(accuracy) / 1_000_000.0;
	(1.0 + accuracy) / (1.0 - accuracy)
}

fn inner_tag(inner: &ValueType) -> Option<u8> {
	INNER_TAGS.iter().find(|(_, ty)| ty == inner).map(|(tag, _)| *tag)
}

fn inner_from_tag(tag: u64) -> Option<ValueType> {
	INNER_TAGS.iter().find(|(t, _)| u64::from(*t) == tag).map(|(_, ty)| ty.clone())
}

fn increment(slot: &mut u64, count: u64, name: &str) {
	let current = *slot;
	*slot = current
		.checked_add(count)
		.unwrap_or_else(|| panic!("digest {name} {current} overflows u64 adding {count}"));
}

fn decrement(slot: &mut u64, count: u64, name: &str) {
	let current = *slot;
	*slot = current
		.checked_sub(count)
		.unwrap_or_else(|| panic!("digest remove of {count} from {name} holding {current}"));
}

fn add_to_store(store: &mut BTreeMap<i32, u64>, name: &str, index: i32, count: u64) {
	let slot = store.entry(index).or_insert(0);
	let current = *slot;
	*slot = current.checked_add(count).unwrap_or_else(|| {
		panic!("digest {name} bucket {index} holding {current} overflows u64 adding {count}")
	});
}

fn remove_from_store(store: &mut BTreeMap<i32, u64>, name: &str, index: i32, count: u64) {
	let Some(slot) = store.get_mut(&index) else {
		panic!("digest remove of {count} from absent {name} bucket {index}");
	};
	let current = *slot;
	let left = current
		.checked_sub(count)
		.unwrap_or_else(|| panic!("digest remove of {count} from {name} bucket {index} holding {current}"));
	if left == 0 {
		store.remove(&index);
	} else {
		*slot = left;
	}
}

#[cfg(test)]
pub mod tests;
