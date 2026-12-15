// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod guest_as_host;
pub mod hooks;
pub(crate) mod member;
pub mod member_store;
pub mod operator;
pub mod publish;
pub mod row;
pub mod rows;
pub mod top_k;

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::OperatorState};
use reifydb_flow_async::{
	operator::state::seal::{coord::Coord, ledger::FiredAt},
	timer::Timer as FlowTimer,
	window::{
		accumulator::{CountedAccumulator, WindowAccumulator},
		engine::{
			KeyspaceFamily,
			config::WindowEngineConfig,
			pane::{PaneEngine, PaneSpans, RollingIndexEntry, RollingPane},
		},
		settings::WindowSettings,
		span::WindowSpan,
	},
};
use reifydb_value::config::ExtensionParams;

use crate::flow::operator::{
	timer::Timer,
	view::ColumnsView,
	windowed::operator::{Emit, KindSet, counted_merge, unmerge_counted},
};

pub(crate) fn all_rows(cols: &impl ColumnsView) -> Vec<usize> {
	(0..cols.row_count()).collect()
}

pub(crate) fn fired_at(timer: &Timer<'_>) -> FiredAt {
	FiredAt::of(&FlowTimer {
		due: timer.due,
		kind: timer.kind,
		key: EncodedKey::new(timer.key),
	})
}

pub(crate) fn window_engine_config(_params: &ExtensionParams) -> WindowEngineConfig {
	WindowEngineConfig::builder().family(KeyspaceFamily::Guest).build()
}

pub(crate) fn rolling_engine<A>(
	spans: PaneSpans<<A::Coord as Coord>::Span>,
) -> PaneEngine<A::GroupKey, A::Coord, A::Accumulator>
where
	A: Emit,
	RollingPane<CountedAccumulator<A::Accumulator>>: OperatorState,
	RollingIndexEntry<A::GroupKey>: OperatorState,
{
	match <A::Kinds as KindSet<A>>::RUNNING {
		true => PaneEngine::running_by(spans, counted_merge::<A>(), unmerge_counted::<A>),
		false => PaneEngine::queue(spans, counted_merge::<A>()),
	}
}

pub(crate) fn rolling_output<A: Emit>(
	aggregator: &A,
	settings: &WindowSettings<A::Coord>,
	pane: <A::Coord as Coord>::Span,
	group: &A::GroupKey,
	newest: A::Coord,
	accumulator: &A::Accumulator,
) -> Option<A::Output> {
	let value = accumulator.finalize()?;
	let end = newest.saturating_sub_span(settings.lag.unwrap_or_default()).add_span(pane);
	let span = WindowSpan::new(end.saturating_sub_span(settings.fixed_size()), end);
	aggregator.build_output(group, span, &value)
}
