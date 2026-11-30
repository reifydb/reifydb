// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_codec::key::encoded::EncodedKeyBuilder;
use reifydb_value::value::{datetime::DateTime, duration::Duration};

use crate::window::coord::ByDateTime;

pub trait Coord: Copy + Ord + Debug {
	type Span: Copy + Ord + Debug + IsZero + Default + Send + Sync;

	const MAX: Self;

	fn saturating_sub_span(self, span: Self::Span) -> Self;

	fn checked_sub_span(self, span: Self::Span) -> Option<Self>;

	fn add_span(self, span: Self::Span) -> Self;

	fn checked_add_span(self, span: Self::Span) -> Option<Self>;

	fn floor_to(self, span: Self::Span) -> Self;

	fn span_since(self, earlier: Self) -> Self::Span;

	fn to_order(self) -> u64;

	fn from_order(order: u64) -> Self;

	fn extend_key(self, builder: EncodedKeyBuilder) -> EncodedKeyBuilder;
}

impl Coord for ByDateTime {
	type Span = Duration;

	const MAX: Self = Self(DateTime::MAX);

	fn saturating_sub_span(self, span: Duration) -> Self {
		Self(self.0.saturating_sub(span))
	}

	fn checked_sub_span(self, span: Duration) -> Option<Self> {
		self.0.checked_sub(span).map(Self)
	}

	fn add_span(self, span: Duration) -> Self {
		Self(self.0 + span)
	}

	fn checked_add_span(self, span: Duration) -> Option<Self> {
		self.0.checked_add(span).map(Self)
	}

	fn floor_to(self, span: Duration) -> Self {
		Self(self.0 - (self.0 % span))
	}

	fn span_since(self, earlier: Self) -> Duration {
		self.0 - earlier.0
	}

	fn to_order(self) -> u64 {
		DateTime::to_order(&self.0)
	}

	fn from_order(order: u64) -> Self {
		Self(DateTime::from_order(order))
	}

	fn extend_key(self, builder: EncodedKeyBuilder) -> EncodedKeyBuilder {
		builder.datetime(&self.0)
	}
}

pub trait IsZero {
	fn is_zero(&self) -> bool;
}

impl IsZero for Duration {
	#[inline]
	fn is_zero(&self) -> bool {
		*self == Duration::zero()
	}
}

#[cfg(test)]
mod tests;
