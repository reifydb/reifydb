// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::{WindowKind, WindowSize};
use reifydb_value::value::{datetime::DateTime, duration::Duration};

use crate::{
	operator::state::seal::coord::Coord,
	window::{
		coord::ByDateTime,
		kind::{rolling::RollingOverTime, session::SessionKind},
	},
};

pub const SEAL_GATE_STEP: Duration = Duration::from_milliseconds_const(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SealSpanDuration(Duration);

impl SealSpanDuration {
	pub fn duration(self) -> Duration {
		self.0
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SealInstant(DateTime);

impl SealInstant {
	pub fn at(self) -> DateTime {
		self.0
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct EvictionInstant(DateTime);

impl EvictionInstant {
	pub fn at(self) -> DateTime {
		self.0
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SealedThrough(DateTime);

impl SealedThrough {
	pub fn from_order(order: u64) -> Self {
		Self(DateTime::from_order(order))
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealRule {
	seal_span: SealSpanDuration,
}

impl SealRule {
	pub fn tumbling(size: Duration, drop_span: Duration) -> Self {
		Self::extended_by_seal(size, drop_span)
	}

	pub fn sliding(size: Duration, drop_span: Duration) -> Self {
		Self::extended_by_seal(size, drop_span)
	}

	pub fn session(gap: Duration, drop_span: Duration) -> Self {
		Self::extended_by_seal(gap, drop_span)
	}

	pub fn rolling(span: Duration, drop_span: Duration) -> Self {
		Self::extended_by_seal(span, drop_span)
	}

	pub fn of(seal_span: Duration) -> Self {
		Self {
			seal_span: SealSpanDuration(seal_span),
		}
	}

	pub fn for_window(kind: &WindowKind, drop_span: Duration) -> Option<Self> {
		match kind {
			WindowKind::Tumbling {
				size: WindowSize::Duration(size),
			} => Some(Self::tumbling(*size, drop_span)),
			WindowKind::Sliding {
				size: WindowSize::Duration(size),
				..
			} => Some(Self::sliding(*size, drop_span)),
			WindowKind::Rolling {
				size: WindowSize::Duration(size),
				lag,
				..
			} => Some(RollingOverTime::new(*size, lag.unwrap_or_default()).seal_rule(drop_span)),
			WindowKind::Session {
				gap,
			} => Some(SessionKind::with_gap(*gap).seal_rule(drop_span)),
			_ => None,
		}
	}

	fn extended_by_seal(base: Duration, drop_span: Duration) -> Self {
		Self {
			seal_span: SealSpanDuration(base.try_add(drop_span).unwrap_or(base)),
		}
	}

	pub fn seal_span(self) -> SealSpanDuration {
		self.seal_span
	}

	pub fn seal_instant(self, event: DateTime) -> SealInstant {
		SealInstant(event.saturating_add(self.seal_span.0).saturating_add(SEAL_GATE_STEP))
	}

	pub fn seal_instant_from_order(self, event_order: u64) -> SealInstant {
		self.seal_instant(DateTime::from_order(event_order))
	}

	pub fn last_sealed(self, at: ByDateTime) -> Option<ByDateTime> {
		at.0.checked_sub(self.seal_span.0)
			.and_then(|sealed_below| sealed_below.checked_sub(SEAL_GATE_STEP))
			.map(ByDateTime)
	}
}

pub fn output_watermark<C: Coord>(operator_watermark: C, drop_span: C::Span) -> C {
	operator_watermark.saturating_sub_span(drop_span)
}

pub fn is_sealed<C: Coord>(event: C, first_admitted: C) -> bool {
	event < first_admitted
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvictionRule {
	span: Duration,
}

impl EvictionRule {
	pub fn rolling(span: Duration) -> Self {
		Self {
			span,
		}
	}

	pub fn eviction_instant(self, event: DateTime) -> EvictionInstant {
		EvictionInstant(event.saturating_add(self.span))
	}

	pub fn eviction_instant_from_order(self, event_order: u64) -> EvictionInstant {
		self.eviction_instant(DateTime::from_order(event_order))
	}
}

#[cfg(test)]
mod tests;
