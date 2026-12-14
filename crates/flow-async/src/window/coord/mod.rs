// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyBuilder};
use reifydb_core::{
	common::{WindowKind, WindowSizeDomain},
	error::CoreError,
	metrics::heap::HeapSize,
	operator_with::ApplyWith,
	state::timer::TimerMove,
};
use reifydb_macro::operator_state;
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::{
	operator::state::seal::{
		coord::{Coord, IsZero},
		domain::SealDomain,
		ledger::{SealLedger, SealLedgerState},
	},
	window::{driver::store::WindowStore, settings::WindowSettings, span::Slot},
};

pub trait TimeStamped {
	fn row_time(&self) -> DateTime;
}

impl TimeStamped for DateTime {
	fn row_time(&self) -> DateTime {
		*self
	}
}

#[operator_state]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByDateTime(pub DateTime);

impl ByDateTime {
	pub fn of(row: &impl TimeStamped) -> Self {
		Self(row.row_time())
	}
}

impl HeapSize for ByDateTime {
	fn heap_size(&self) -> usize {
		0
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct SlotSpan {
	slots: u64,
}

impl SlotSpan {
	pub const ZERO: Self = Self {
		slots: 0,
	};

	pub fn of(slots: u64) -> Self {
		Self {
			slots,
		}
	}

	pub fn slots(self) -> u64 {
		self.slots
	}
}

impl IsZero for SlotSpan {
	#[inline]
	fn is_zero(&self) -> bool {
		self.slots == 0
	}
}

#[operator_state]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByU8(pub u64);

impl HeapSize for ByU8 {
	fn heap_size(&self) -> usize {
		0
	}
}

impl Coord for ByU8 {
	type Span = SlotSpan;

	const MAX: Self = Self(u64::MAX);

	fn saturating_sub_span(self, span: SlotSpan) -> Self {
		Self(self.0.saturating_sub(span.slots))
	}

	fn checked_sub_span(self, span: SlotSpan) -> Option<Self> {
		self.0.checked_sub(span.slots).map(Self)
	}

	fn add_span(self, span: SlotSpan) -> Self {
		Self(self.0 + span.slots)
	}

	fn checked_add_span(self, span: SlotSpan) -> Option<Self> {
		self.0.checked_add(span.slots).map(Self)
	}

	fn floor_to(self, span: SlotSpan) -> Self {
		Self(self.0 - (self.0 % span.slots))
	}

	fn span_since(self, earlier: Self) -> SlotSpan {
		SlotSpan {
			slots: self.0 - earlier.0,
		}
	}

	fn to_order(self) -> u64 {
		self.0
	}

	fn from_order(order: u64) -> Self {
		Self(order)
	}

	fn extend_key(self, builder: EncodedKeyBuilder) -> EncodedKeyBuilder {
		builder.u64(self.0)
	}
}

impl SealDomain for ByU8 {
	type SealSpan = SlotSpan;

	const SIZE_DOMAIN: WindowSizeDomain = WindowSizeDomain::Slots;

	fn arms_timer() -> bool {
		false
	}

	fn seal_span_of_window(kind: &WindowKind, with: &ApplyWith) -> Result<Option<SlotSpan>, ValueError> {
		let count = ApplyWith::window_slots_of(kind)?;
		let Some(drop_span) = with.drop_slots()? else {
			return Ok(None);
		};
		Ok(Some(SlotSpan::of(count.saturating_add(drop_span))))
	}

	fn window_settings_of(with: &ApplyWith) -> Result<WindowSettings<Self>, ValueError> {
		let Some((kind, _)) = with.windows.one()? else {
			return Err(CoreError::OperatorWithWindowMissing.into());
		};
		Ok(WindowSettings {
			kind: kind.clone(),
			size: Some(SlotSpan::of(with.window_slots()?)),
			pane: None,
			lag: None,
			slide: with.window_slide_slots()?.map(SlotSpan::of),
			gap: None,
			drop: SlotSpan::of(with.drop_slots()?.unwrap_or(0)),
			immutable: with.immutable_slots()?.map(SlotSpan::of),
		})
	}

	fn observe(store: &mut dyn WindowStore, newest: Self, _seal_span: SlotSpan) -> Result<(), ValueError> {
		SealLedger::observe(store, newest.to_order())?;
		Ok(())
	}

	fn operator_watermark(store: &mut dyn WindowStore) -> Result<Self, ValueError> {
		Ok(Self::from_order(SealLedger::read_order(store)?.unwrap_or(0)))
	}

	fn first_admitted(operator_watermark: Self, seal_span: SlotSpan) -> Self {
		operator_watermark.saturating_sub_span(seal_span)
	}

	fn rearm_decay(
		_store: &mut dyn WindowStore,
		_size: SlotSpan,
		_lag: Option<SlotSpan>,
		_before: Option<u64>,
		_after: Option<u64>,
	) -> Result<(), ValueError> {
		Ok(())
	}

	fn rearm_seal(
		_store: &mut dyn WindowStore,
		_seal_span: SlotSpan,
		_before: Option<u64>,
		_after: Option<u64>,
	) -> Result<(), ValueError> {
		Ok(())
	}

	fn seal_move(
		_seal_span: SlotSpan,
		_key: EncodedKey,
		_before: Option<u64>,
		_after: Option<u64>,
	) -> Option<TimerMove> {
		None
	}

	fn arm_forget_pass(
		_store: &mut dyn WindowStore,
		_ledger: SealLedgerState,
		_fired: DateTime,
		_seal_span: SlotSpan,
	) -> Result<(), ValueError> {
		Ok(())
	}

	fn retry_forget_pass(_store: &mut dyn WindowStore, _fired: DateTime) -> Result<(), ValueError> {
		Ok(())
	}
}

impl Slot for ByU8 {
	type Coord = ByU8;

	fn order_key(&self) -> ByU8 {
		*self
	}
}

#[cfg(test)]
mod tests;
