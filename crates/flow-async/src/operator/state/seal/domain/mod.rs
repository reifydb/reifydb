// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	common::{WindowKind, WindowSize, WindowSizeDomain},
	error::CoreError,
	operator_with::{ApplyWith, WindowKnobs},
	state::timer::{TimerKind, TimerMove},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration},
};

use crate::{
	operator::state::seal::{
		coord::Coord,
		gate::{EvictionGate, rearm_seal, seal_move},
		ledger::{SealLedger, SealLedgerState},
		rule::{SEAL_GATE_STEP, SealRule},
	},
	window::{
		coord::ByDateTime, driver::store::WindowStore, kind::rolling::RollingOverTime, settings::WindowSettings,
	},
};

const ROLLING_DECAY_TIMER_KEY: &[u8] = b"rolling-decay";

pub trait SealDomain: Coord {
	type SealSpan: Copy + Debug + Send + Sync;

	const SIZE_DOMAIN: WindowSizeDomain;

	fn arms_timer() -> bool;

	fn seal_span_of(with: &ApplyWith) -> Result<Option<Self::SealSpan>, ValueError> {
		let Some((kind, _)) = with.windows.one()? else {
			return Err(CoreError::OperatorWithWindowMissing.into());
		};
		Self::seal_span_of_window(kind, with)
	}

	fn seal_span_of_window(kind: &WindowKind, with: &ApplyWith) -> Result<Option<Self::SealSpan>, ValueError>;

	fn window_settings_of(with: &ApplyWith) -> Result<WindowSettings<Self>, ValueError>;

	fn observe(store: &mut dyn WindowStore, newest: Self, seal_span: Self::SealSpan) -> Result<(), ValueError>;

	fn operator_watermark(store: &mut dyn WindowStore) -> Result<Self, ValueError>;

	fn first_admitted(operator_watermark: Self, seal_span: Self::SealSpan) -> Self;

	fn rearm_decay(
		store: &mut dyn WindowStore,
		size: Self::Span,
		lag: Option<Self::Span>,
		before: Option<u64>,
		after: Option<u64>,
	) -> Result<(), ValueError>;

	fn rearm_seal(
		store: &mut dyn WindowStore,
		seal_span: Self::SealSpan,
		before: Option<u64>,
		after: Option<u64>,
	) -> Result<(), ValueError>;

	fn seal_move(
		seal_span: Self::SealSpan,
		key: EncodedKey,
		before: Option<u64>,
		after: Option<u64>,
	) -> Option<TimerMove>;

	fn arm_forget_pass(
		store: &mut dyn WindowStore,
		ledger: SealLedgerState,
		fired: DateTime,
		seal_span: Self::SealSpan,
	) -> Result<(), ValueError>;

	fn retry_forget_pass(store: &mut dyn WindowStore, fired: DateTime) -> Result<(), ValueError>;

	fn arm_seal_slice(store: &mut dyn WindowStore, fired: DateTime) -> Result<(), ValueError>;
}

impl SealDomain for ByDateTime {
	type SealSpan = Duration;

	const SIZE_DOMAIN: WindowSizeDomain = WindowSizeDomain::Time;

	fn arms_timer() -> bool {
		true
	}

	fn seal_span_of_window(kind: &WindowKind, with: &ApplyWith) -> Result<Option<Duration>, ValueError> {
		if let Some(WindowSize::Slots(count)) = kind.size() {
			return Err(CoreError::OperatorWithWindowSizeSlots {
				count: *count,
			}
			.into());
		}
		let drop_span = with.drop_duration()?.unwrap_or_else(Duration::zero);
		Ok(SealRule::for_window(kind, drop_span).map(|rule| rule.seal_span().duration()))
	}

	fn window_settings_of(with: &ApplyWith) -> Result<WindowSettings<Self>, ValueError> {
		let Some((kind, _)) = with.windows.one()? else {
			return Err(CoreError::OperatorWithWindowMissing.into());
		};
		let (size, gap) = match with.window_session_gap() {
			Some(gap) => (None, Some(gap)),
			None => (Some(with.window_duration()?), None),
		};
		let knobs = WindowKnobs::from_operator_with(with)?;
		let (pane, lag) = match kind {
			WindowKind::Rolling {
				pane,
				lag,
				..
			} => (*pane, *lag),
			_ => (None, None),
		};
		Ok(WindowSettings {
			kind: kind.clone(),
			size,
			pane,
			lag,
			slide: with.window_slide_duration()?,
			gap,
			drop: knobs.drop.unwrap_or_else(Duration::zero),
			immutable: knobs.immutable,
		})
	}

	fn observe(store: &mut dyn WindowStore, newest: Self, seal_span: Duration) -> Result<(), ValueError> {
		let at = newest.0.saturating_add(seal_span).saturating_add(SEAL_GATE_STEP);
		store.arm_timer(at, TimerKind::Seal, &EncodedKey::new(Vec::new()))
	}

	fn operator_watermark(store: &mut dyn WindowStore) -> Result<Self, ValueError> {
		let ledger = SealLedger::read_order(store)?.unwrap_or(0);
		let flow_watermark = store.flow_watermark()?.map_or(0, |at| at.to_order());
		Ok(Self::from_order(ledger.max(flow_watermark)))
	}

	fn first_admitted(operator_watermark: Self, seal_span: Duration) -> Self {
		Self(SealRule::of(seal_span).last_sealed(operator_watermark).map_or(DateTime::MIN, |last_sealed| {
			last_sealed.0.saturating_add(Duration::from_nanoseconds_const(1))
		}))
	}

	fn rearm_decay(
		store: &mut dyn WindowStore,
		size: Duration,
		lag: Option<Duration>,
		before: Option<u64>,
		after: Option<u64>,
	) -> Result<(), ValueError> {
		let span = RollingOverTime::new(size, lag.unwrap_or_default()).span();
		EvictionGate::new(span).rearm(store, &EncodedKey::new(ROLLING_DECAY_TIMER_KEY), before, after)
	}

	fn rearm_seal(
		store: &mut dyn WindowStore,
		seal_span: Duration,
		before: Option<u64>,
		after: Option<u64>,
	) -> Result<(), ValueError> {
		rearm_seal(store, SealRule::of(seal_span), &EncodedKey::new(Vec::new()), before, after)
	}

	fn seal_move(
		seal_span: Duration,
		key: EncodedKey,
		before: Option<u64>,
		after: Option<u64>,
	) -> Option<TimerMove> {
		Some(seal_move(SealRule::of(seal_span), key, before, after))
	}

	fn arm_forget_pass(
		store: &mut dyn WindowStore,
		ledger: SealLedgerState,
		fired: DateTime,
		seal_span: Duration,
	) -> Result<(), ValueError> {
		if ledger.forget_pass_armed.is_some() {
			return Ok(());
		}
		let due = fired.saturating_add(seal_span);
		store.arm_timer(due, store.forget_pass_kind(), &EncodedKey::new(Vec::new()))?;
		SealLedger::record_forget_pass(store, ledger, due)
	}

	fn retry_forget_pass(store: &mut dyn WindowStore, fired: DateTime) -> Result<(), ValueError> {
		let due = fired.saturating_add(SEAL_GATE_STEP);
		store.arm_timer(due, store.forget_pass_kind(), &EncodedKey::new(Vec::new()))?;
		SealLedger::set_forget_pass_armed(store, Some(due))
	}

	fn arm_seal_slice(store: &mut dyn WindowStore, fired: DateTime) -> Result<(), ValueError> {
		store.arm_timer(fired, TimerKind::SealSlice, &EncodedKey::new(Vec::new()))
	}
}

#[cfg(test)]
mod tests;
