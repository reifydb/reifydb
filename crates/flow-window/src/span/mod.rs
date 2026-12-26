// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_codec::row::operator::state::StateCodec;
use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;
use reifydb_value::value::datetime::DateTime;

use crate::{
	coord::{ByDateTime, ByU8},
	state::seal::coord::{Coord, IsZero},
};

mod internal {
	pub trait Internal {}
}

impl internal::Internal for ByDateTime {}

impl internal::Internal for ByU8 {}

pub trait WindowAnchor: internal::Internal + Slot<Coord = Self> + Coord {
	fn as_time(self) -> Option<DateTime>;
}

impl WindowAnchor for ByDateTime {
	fn as_time(self) -> Option<DateTime> {
		Some(self.0)
	}
}

impl WindowAnchor for ByU8 {
	fn as_time(self) -> Option<DateTime> {
		None
	}
}

pub type SlotSpan<S> = <<S as Slot>::Coord as Coord>::Span;

pub trait Slot: Copy + Ord + Debug + StateCodec {
	type Coord: Coord;

	fn order_key(&self) -> Self::Coord;
}

impl Slot for ByDateTime {
	type Coord = ByDateTime;

	fn order_key(&self) -> ByDateTime {
		*self
	}
}

#[operator_state]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WindowSpan<T> {
	pub start: T,
	pub end: T,
}

impl<T: HeapSize> HeapSize for WindowSpan<T> {
	fn heap_size(&self) -> usize {
		self.start.heap_size() + self.end.heap_size()
	}
}

impl<C> WindowSpan<C>
where
	C: Coord,
{
	#[inline]
	pub fn for_coord(coord: C, span: C::Span) -> Self {
		assert!(!span.is_zero(), "WindowSpan::for_coord: span must be > 0");
		let start = coord.floor_to(span);
		Self {
			start,
			end: start.add_span(span),
		}
	}

	pub fn checked_for_coord(coord: C, span: C::Span) -> Option<Self> {
		assert!(!span.is_zero(), "WindowSpan::checked_for_coord: span must be > 0");
		let start = coord.floor_to(span);
		Some(Self {
			start,
			end: start.checked_add_span(span)?,
		})
	}

	pub fn covering(coord: C, size: C::Span, slide: C::Span) -> Option<Vec<Self>> {
		assert!(!size.is_zero(), "WindowSpan::covering: size must be > 0");
		assert!(!slide.is_zero(), "WindowSpan::covering: slide must be > 0");
		assert!(slide < size, "WindowSpan::covering: slide must be below size");
		let mut spans = Vec::new();
		let mut start = coord.saturating_sub_span(size).floor_to(slide);
		while start <= coord {
			let end = start.checked_add_span(size)?;
			if coord < end {
				spans.push(Self {
					start,
					end,
				});
			}
			start = start.add_span(slide);
		}
		Some(spans)
	}

	pub fn clamped_for_coord(coord: C, span: C::Span) -> Self {
		let start = match coord.floor_to(span) {
			start if start == C::MAX => start.saturating_sub_span(span),
			start => start,
		};
		Self {
			start,
			end: start.add_span(span),
		}
	}

	pub fn clamped_covering(coord: C, size: C::Span, slide: C::Span) -> Vec<Self> {
		let mut spans = Vec::new();
		let mut next = Some(coord.saturating_sub_span(size).floor_to(slide));
		while let Some(start) = next.filter(|start| *start <= coord && *start < C::MAX) {
			if start.checked_add_span(size).is_none_or(|end| coord < end) {
				spans.push(Self {
					start,
					end: start.add_span(size),
				});
			}
			next = start.checked_add_span(slide);
		}
		spans
	}

	#[inline]
	pub fn new(start: C, end: C) -> Self {
		assert!(start < end, "WindowSpan::new: start ({start:?}) must be < end ({end:?})");
		Self {
			start,
			end,
		}
	}

	#[inline]
	pub fn duration(&self) -> C::Span {
		self.end.span_since(self.start)
	}

	#[inline]
	pub fn contains(&self, coord: C) -> bool {
		coord >= self.start && coord < self.end
	}

	#[inline]
	pub fn next(&self) -> Self {
		let span = self.duration();
		Self {
			start: self.end,
			end: self.end.add_span(span),
		}
	}
}

#[cfg(test)]
mod tests;
