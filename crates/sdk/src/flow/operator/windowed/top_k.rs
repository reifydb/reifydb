// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, fmt::Debug, hash::Hash};

use reifydb_codec::{
	key::encoded::{EncodedKey, IntoEncodedKey},
	row::operator::state::StateCodec,
};
use reifydb_flow_window::{
	driver::rolling::{RollingHooks, RollingRunner, route_rolling},
	engine::pane::{PaneApplied, PaneEngine, PanePublisher, PaneSpans},
	settings::WindowSettings,
	state::seal::{coord::Coord, domain::SealDomain},
};
use reifydb_model::{
	common::{OnEmpty, WindowKind, WindowNeeds, WindowRequirements},
	error::CoreError,
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	internal_err,
	key::operator::state::group::GroupId,
	metrics::heap::{HeapSize, OperatorSample},
	operator_with::ApplyWith,
	state::timer::StateStore,
};
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	util::hash::xxh3_128,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::{operator::OperatorColumn, row::OutputRows},
		context::{GuestContext, Target, Windowed},
		parameter::OperatorParameter,
		timer::Timer,
		view::ChangeView,
		windowed::{
			fired_at,
			guest_as_host::GuestAsHost,
			operator::{Contribution, Emit, KindSet, WindowedOperator},
			rolling_engine, rolling_output,
			rows::SdkRows,
		},
	},
};

type SealSpan<A> = <<A as WindowedOperator>::Coord as SealDomain>::SealSpan;
type Sk<A> = <<A as WindowedOperator>::Output as OutputRows>::Key;
type Rw<A> = <<A as WindowedOperator>::Output as OutputRows>::Row;
type Ranking<A> = BTreeMap<Sk<A>, (RowNumber, DateTime, Rw<A>)>;

pub(crate) enum TopKRow<R> {
	Insert(RowNumber, DateTime, R),
	Update(RowNumber, DateTime, R, R),
	Remove(RowNumber, DateTime, R),
}

pub(crate) struct TopKPublisher<'f, A: Emit> {
	aggregator: &'f A,
	settings: &'f WindowSettings<A::Coord>,
	pane: <A::Coord as Coord>::Span,
}

impl<A> PanePublisher<A::GroupKey, A::Coord, A::Accumulator> for TopKPublisher<'_, A>
where
	A: Emit,
	A::Output: OutputRows + IntoIterator<Item = (Sk<A>, Rw<A>)>,
	Sk<A>: Clone + Ord,
	Rw<A>: Clone + PartialEq,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	for<'a> &'a Sk<A>: IntoEncodedKey,
{
	type Published = Ranking<A>;
	type Emit = TopKRow<Rw<A>>;

	fn publish(
		&self,
		store: &mut dyn StateStore,
		group: &A::GroupKey,
		group_id: GroupId,
		newest: A::Coord,
		prior: Option<Ranking<A>>,
		value: Option<&A::Accumulator>,
		applied: &mut PaneApplied<TopKRow<Rw<A>>>,
	) -> Result<Option<Ranking<A>>, ValueError> {
		let prior = prior.unwrap_or_default();
		let ranking: BTreeMap<Sk<A>, Rw<A>> = match value {
			Some(value) => rolling_output(self.aggregator, self.settings, self.pane, group, newest, value)
				.map(|rows| rows.into_iter().collect())
				.unwrap_or_default(),
			None => BTreeMap::new(),
		};
		let added: Vec<&Sk<A>> = ranking.keys().filter(|sk| !prior.contains_key(*sk)).collect();
		let added_keys: Vec<EncodedKey> = added.iter().map(|sk| row_key(group, *sk)).collect();
		let numbers = store.get_or_create_row_numbers(group_id, &added_keys)?;
		let mut next: Ranking<A> = BTreeMap::new();
		let mut freed: Vec<EncodedKey> = Vec::new();
		for (sk, (number, first, old)) in prior {
			match ranking.get(&sk) {
				Some(new) => {
					if *new != old {
						applied.emits.push(TopKRow::Update(number, first, old, new.clone()));
					}
					next.insert(sk, (number, first, new.clone()));
				}
				None => {
					freed.push(row_key(group, &sk));
					applied.emits.push(TopKRow::Remove(number, first, old));
				}
			}
		}
		let batch_time = store.batch_time();
		for (sk, (number, is_new)) in added.into_iter().zip(numbers) {
			let new = ranking[sk].clone();
			applied.emits.push(if is_new {
				TopKRow::Insert(number, batch_time, new.clone())
			} else {
				TopKRow::Update(number, batch_time, new.clone(), new.clone())
			});
			next.insert(sk.clone(), (number, batch_time, new));
		}
		if !freed.is_empty() {
			store.remove_row_number(group_id, &freed)?;
		}
		Ok((!next.is_empty()).then_some(next))
	}

	fn assign_row_number(
		&self,
		_emit: &mut Self::Emit,
		_published: &mut Self::Published,
		_row: RowNumber,
	) -> Result<(), ValueError> {
		internal_err!("a top-k publisher never defers a row number")
	}
}

pub(crate) struct TopKHooks<'f, A: Emit> {
	aggregator: &'f A,
	settings: &'f WindowSettings<A::Coord>,
	pane: <A::Coord as Coord>::Span,
}

impl<A> RollingHooks for TopKHooks<'_, A>
where
	A: Emit,
	A::Output: OutputRows + IntoIterator<Item = (Sk<A>, Rw<A>)>,
	Sk<A>: Clone + Ord,
	Rw<A>: Clone + PartialEq,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	for<'a> &'a Sk<A>: IntoEncodedKey,
{
	type Group = A::GroupKey;
	type Coord = A::Coord;
	type Accumulator = A::Accumulator;
	type Published = Ranking<A>;
	type Emit = TopKRow<Rw<A>>;
	type Out = Vec<TopKRow<Rw<A>>>;

	fn new_accumulator(&self) -> A::Accumulator {
		self.aggregator.new_accumulator(self.settings)
	}

	fn publisher(
		&self,
	) -> impl PanePublisher<A::GroupKey, A::Coord, A::Accumulator, Published = Ranking<A>, Emit = TopKRow<Rw<A>>> {
		TopKPublisher {
			aggregator: self.aggregator,
			settings: self.settings,
			pane: self.pane,
		}
	}

	fn emit(&mut self, emits: Vec<TopKRow<Rw<A>>>) -> Result<Vec<TopKRow<Rw<A>>>, ValueError> {
		Ok(emits)
	}
}

fn row_key<G, S>(group: &G, secondary: &S) -> EncodedKey
where
	for<'a> &'a G: IntoEncodedKey,
	for<'a> &'a S: IntoEncodedKey,
{
	EncodedKey::builder()
		.raw(group.into_encoded_key().as_slice())
		.raw(secondary.into_encoded_key().as_slice())
		.build()
}

pub struct TopKDriver<A>
where
	A: Emit,
	A::Output: OutputRows + IntoIterator<Item = (Sk<A>, Rw<A>)>,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	for<'a> &'a Sk<A>: IntoEncodedKey,
{
	aggregator: A,
	engine: PaneEngine<A::GroupKey, A::Coord, A::Accumulator>,
	runner: RollingRunner<A::Coord>,
	pane: <A::Coord as Coord>::Span,
	seal_span: Option<SealSpan<A>>,
	settings: WindowSettings<A::Coord>,
}

impl<A> TopKDriver<A>
where
	A: Emit + Send + Sync + 'static,
	A::Output: OutputRows + IntoIterator<Item = (Sk<A>, Rw<A>)>,
	A::GroupKey: Send + Sync,
	A::Accumulator: Send + Sync,
	Contribution<A>: Send + Sync + StateCodec + HeapSize,
	Sk<A>: Clone + Eq + Hash + Debug + StateCodec + HeapSize + Send + Sync,
	Rw<A>: Clone + Debug + PartialEq + StateCodec + HeapSize + Send + Sync,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	for<'a> &'a Sk<A>: IntoEncodedKey,
{
	fn emit_rows(ctx: &mut impl GuestContext, rows: Vec<TopKRow<Rw<A>>>) -> Result<(), SdkError> {
		let mut inserts: Vec<(RowNumber, DateTime, Rw<A>)> = Vec::new();
		let mut updates: Vec<(RowNumber, DateTime, Rw<A>, Rw<A>)> = Vec::new();
		let mut removes: Vec<(RowNumber, DateTime, Rw<A>)> = Vec::new();
		for row in rows {
			match row {
				TopKRow::Insert(number, time, value) => inserts.push((number, time, value)),
				TopKRow::Update(number, time, prior, value) => {
					updates.push((number, time, prior, value))
				}
				TopKRow::Remove(number, time, value) => removes.push((number, time, value)),
			}
		}
		let row_numbers: Vec<RowNumber> = inserts.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = inserts.iter().map(|(_, time, _)| *time).collect();
		ctx.emit_insert(Target::All, inserts.iter().map(|(.., data)| data), &row_numbers, &times)?;
		let row_numbers: Vec<RowNumber> = updates.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = updates.iter().map(|(_, time, ..)| *time).collect();
		ctx.emit_update(
			Target::All,
			updates.iter().map(|(_, _, prior, _)| prior),
			updates.iter().map(|(.., new)| new),
			&row_numbers,
			&times,
			&times,
		)?;
		let row_numbers: Vec<RowNumber> = removes.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = removes.iter().map(|(_, time, _)| *time).collect();
		ctx.emit_remove(Target::All, removes.iter().map(|(.., data)| data), &row_numbers, &times)?;
		Ok(())
	}
}

impl<A> OperatorMetadata for TopKDriver<A>
where
	A: Emit + 'static,
	A::Output: OutputRows + IntoIterator<Item = (Sk<A>, Rw<A>)>,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	for<'a> &'a Sk<A>: IntoEncodedKey,
{
	const NAME: &'static str = A::NAME;
	const VERSION: &'static str = A::VERSION;
	const DESCRIPTION: &'static str = A::DESCRIPTION;
	const PARAMETERS: &'static [OperatorParameter] = A::PARAMETERS;
	const INPUT_COLUMNS: &'static [OperatorColumn] = A::INPUT_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = A::OUTPUT_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = A::CAPABILITIES;
}

impl<A> MountedOperator for TopKDriver<A>
where
	A: Emit + Send + Sync + 'static,
	A::Output: OutputRows + IntoIterator<Item = (Sk<A>, Rw<A>)>,
	A::GroupKey: Send + Sync,
	A::Accumulator: Send + Sync,
	Contribution<A>: Send + Sync + StateCodec + HeapSize,
	Sk<A>: Clone + Eq + Hash + Debug + StateCodec + HeapSize + Send + Sync,
	Rw<A>: Clone + Debug + PartialEq + StateCodec + HeapSize + Send + Sync,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	for<'a> &'a Sk<A>: IntoEncodedKey,
{
	type Class = Windowed;

	const WINDOW: WindowRequirements = WindowRequirements {
		takes_window: true,
		kinds: &["rolling"],
		domain: <A::Coord as SealDomain>::SIZE_DOMAIN,
		needs: WindowNeeds::PANE,
	};

	fn sample(&self) -> Option<OperatorSample> {
		Some(OperatorSample::default().with_drops(self.runner.drops()))
	}

	fn create(operator_id: OperatorId, params: &ExtensionParams, with: &ApplyWith) -> Result<Self, SdkError> {
		with.reject_forget()?;
		with.require_window("rolling")?;
		let seal_span = <A::Coord as SealDomain>::seal_span_of(with)?;
		let settings = <A::Coord as SealDomain>::window_settings_of(with)?;
		if matches!(
			settings.kind,
			WindowKind::Rolling {
				on_empty: OnEmpty::Carry,
				..
			}
		) {
			return Err(ValueError::from(CoreError::OperatorRollingCarryUnsupported {
				operator: A::NAME,
			})
			.into());
		}
		let aggregator = A::create(operator_id, params)?;
		aggregator.check_window(&settings)?;
		let Some(pane) = settings.pane else {
			return Err(ValueError::from(CoreError::OperatorWithPaneMissing).into());
		};
		if !<A::Kinds as KindSet<A>>::compacts(&aggregator.new_accumulator(&settings)) {
			return Err(ValueError::from(CoreError::OperatorRollingUnbounded {
				operator: A::NAME,
			})
			.into());
		}
		let spans = PaneSpans {
			size: settings.fixed_size(),
			lag: settings.lag.unwrap_or_default(),
			drop: settings.drop,
			retract: settings.immutable.unwrap_or(settings.drop),
		};
		Ok(Self {
			aggregator,
			engine: rolling_engine::<A>(spans),
			runner: RollingRunner::new(operator_id, spans.size, spans.lag, Some(pane)),
			pane,
			seal_span,
			settings,
		})
	}

	fn on_timer(&mut self, ctx: &mut impl GuestContext, timer: Timer<'_>) -> Result<(), SdkError> {
		if self.seal_span.is_none() || !<A::Coord as SealDomain>::arms_timer() {
			return Ok(());
		}
		let Self {
			aggregator,
			engine,
			runner,
			pane,
			settings,
			..
		} = &mut *self;
		let mut hooks = TopKHooks {
			aggregator: &*aggregator,
			settings: &*settings,
			pane: *pane,
		};
		let rows = runner.on_timer(engine, &mut GuestAsHost(ctx), timer.kind, fired_at(&timer), &mut hooks)?;
		Self::emit_rows(ctx, rows)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext, change: impl ChangeView) -> Result<(), SdkError> {
		let routed =
			route_rolling(&mut SdkRows::new(&self.aggregator, ctx, &change), Some(self.pane), &|group| {
				GroupId::window(xxh3_128(group.into_encoded_key().as_slice()), 0)
			})?;
		if routed.is_empty() && ctx.batch_place().is_whole() {
			return Ok(());
		}
		let Self {
			aggregator,
			engine,
			runner,
			pane,
			settings,
			..
		} = &mut *self;
		let mut hooks = TopKHooks {
			aggregator: &*aggregator,
			settings: &*settings,
			pane: *pane,
		};
		let rows = runner.apply(engine, &mut GuestAsHost(ctx), routed, &mut hooks)?;
		Self::emit_rows(ctx, rows)
	}
}
