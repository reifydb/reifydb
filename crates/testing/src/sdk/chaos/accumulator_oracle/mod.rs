// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, BTreeSet, HashMap};

use reifydb_flow_async::{operator::host::TxnHostContext, transaction::FlowTransaction};
use reifydb_flow_host::dispatcher::HostDispatcher;
use reifydb_flow_window::{
	accumulator::{Contributions as _, CountedAccumulator, MergeAccumulator, WindowAccumulator, one},
	coord::ByDateTime,
	settings::WindowSettings,
	span::WindowSpan,
	state::seal::{
		coord::{Coord, IsZero},
		domain::SealDomain,
	},
};
use reifydb_model::{
	common::{CommitVersion, OperatorClass, WindowSizeDomain},
	interface::catalog::flow::OperatorId,
	operator_with::ApplyWith,
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_sdk::flow::operator::{
	OperatorMetadata,
	binding::context::PortContext,
	column::row::Row,
	windowed::operator::{CarryEmit, Contribution, Contributions, Emit, WindowedOperator},
};

use super::context::ChaosContext;
use crate::{
	chaos::operator::{event::ChaosBatch, view::MaterializedView},
	sdk::{
		binding::{Answered, in_process_context},
		chaos::accumulator_oracle::{
			carry::bucket_carry,
			rolling::{combine_rolling, fan_out, rolling_pane, rolling_windows},
			tumbling::{apply_leg, materialize_outputs},
		},
		in_process::transaction::TestFlowTransaction,
	},
};

mod carry;
mod rolling;
mod tumbling;

fn with_oracle_ctx<M, R>(chaos: &ChaosContext, f: impl FnOnce(&mut PortContext<'_, HostDispatcher<'_>>) -> R) -> R
where
	M: OperatorMetadata,
{
	let mut txn = TestFlowTransaction::new(CommitVersion(1), Clock::Mock(MockClock::new(0)));
	for (dictionary, values) in &chaos.dictionaries {
		txn.catalog().cache().set_dictionary(dictionary.id, CommitVersion(1), Some(dictionary.clone()));
		txn.dictionary_allocators()
			.intern_batch(dictionary, values)
			.unwrap_or_else(|err| panic!("oracle dictionary seed failed: {err}"));
	}
	let mut host = TxnHostContext::new(&mut txn, OperatorId(1));
	let Answered {
		returned,
		emitted,
	} = in_process_context::<M, _>(&mut host, OperatorId(1), OperatorClass::Windowed, f);
	emitted.unwrap_or_else(|err| panic!("oracle host call failed: {err}"));
	returned
}

type TumblingCoord<A> = <A as WindowedOperator>::Coord;
type Group<A> = <A as WindowedOperator>::GroupKey;
type WindowKey<A> = (Group<A>, TumblingCoord<A>);

pub fn tumbling_accumulator_oracle<A>(
	aggregate: &A,
	settings: &WindowSettings<A::Coord>,
	ctx: &ChaosContext,
	batches: &[ChaosBatch],
	output_key_columns: &[String],
) -> MaterializedView
where
	A: Emit,
	A::Output: Row,
{
	let mut accumulators: HashMap<WindowKey<A>, Counted<A>> = HashMap::new();
	let mut spans: HashMap<WindowKey<A>, WindowSpan<TumblingCoord<A>>> = HashMap::new();
	let mut high_water: HashMap<Group<A>, TumblingCoord<A>> = HashMap::new();
	let mut last_visible: HashMap<WindowKey<A>, A::Output> = HashMap::new();

	for batch in batches {
		let snapshot = HashMap::new();
		let mut touched: BTreeSet<WindowKey<A>> = BTreeSet::new();

		fan_out(batch, |row, is_add| {
			apply_leg(
				aggregate,
				ctx,
				settings,
				row,
				is_add,
				&snapshot,
				&mut accumulators,
				&mut spans,
				&mut touched,
			)
		});

		for key in touched {
			let hw = high_water.entry(key.0.clone()).or_insert(key.1);
			if key.1 > *hw {
				*hw = key.1;
			}
			let finalized = accumulators.get(&key).and_then(|a| a.finalize());
			if let Some(value) = finalized
				&& let Some(span) = spans.get(&key).copied()
				&& let Some(out) = aggregate.build_output(&key.0, span, &value)
			{
				last_visible.insert(key.clone(), out);
			} else {
				last_visible.remove(&key);
			}
		}
	}

	materialize_outputs(last_visible.into_values(), A::OUTPUT_COLUMNS, ctx.now(), output_key_columns)
}

type RollingCoord<A> = <A as WindowedOperator>::Coord;
type RollingGroup<A> = <A as WindowedOperator>::GroupKey;

type Counted<A> = CountedAccumulator<<A as WindowedOperator>::Accumulator>;

type RollingContribution<A> = Contribution<A>;

enum Leg<C> {
	Add(C),
	Remove(C),
}

pub fn rolling_accumulator_oracle<A>(
	aggregate: &A,
	with: &ApplyWith,
	ctx: &ChaosContext,
	batches: &[ChaosBatch],
	output_key_columns: &[String],
) -> MaterializedView
where
	A: Emit + WindowedOperator<Coord = ByDateTime>,
	A::Accumulator: MergeAccumulator,
	A::Output: Row,
{
	let settings = <ByDateTime as SealDomain>::window_settings_of(with).expect("rolling oracle window settings");
	let pane = rolling_pane::<A>(&settings);
	let outputs: Vec<A::Output> = rolling_windows(aggregate, &settings, ctx, batches)
		.into_iter()
		.filter_map(|(group, panes)| combine_rolling(aggregate, &settings, pane, &group, &panes))
		.collect();
	materialize_outputs(outputs.into_iter(), A::OUTPUT_COLUMNS, ctx.now(), output_key_columns)
}

type CarryCoord<A> = <A as WindowedOperator>::Coord;
type CarryGroup<A> = <A as WindowedOperator>::GroupKey;
type CarryWindowKey<A> = (CarryGroup<A>, CarryCoord<A>);

type CarryContribution<A> = Contribution<A>;
type CarryBuckets<A> = BTreeMap<CarryWindowKey<A>, (WindowSpan<CarryCoord<A>>, Vec<Leg<CarryContribution<A>>>)>;

struct CarryGroupState<C, Carry> {
	high_water: Option<C>,
	immutable_up_to: Option<C>,
	immutable_carry: Option<Carry>,
	windows: BTreeMap<C, Option<Carry>>,
}

impl<C, Carry> Default for CarryGroupState<C, Carry> {
	fn default() -> Self {
		Self {
			high_water: None,
			immutable_up_to: None,
			immutable_carry: None,
			windows: BTreeMap::new(),
		}
	}
}

pub fn tumbling_carry_accumulator_oracle<A>(
	aggregate: &A,
	settings: &WindowSettings<A::Coord>,
	ctx: &ChaosContext,
	batches: &[ChaosBatch],
	output_key_columns: &[String],
) -> MaterializedView
where
	A: CarryEmit,
	A::Output: Row,
{
	let mut accumulators: HashMap<CarryWindowKey<A>, Counted<A>> = HashMap::new();
	let mut spans: HashMap<CarryWindowKey<A>, WindowSpan<CarryCoord<A>>> = HashMap::new();
	let mut metas: HashMap<CarryGroup<A>, CarryGroupState<CarryCoord<A>, A::Carry>> = HashMap::new();
	let mut last_visible: HashMap<CarryWindowKey<A>, A::Output> = HashMap::new();
	let below_first_admitted =
		<A::Coord as SealDomain>::SIZE_DOMAIN == WindowSizeDomain::Time || !settings.drop.is_zero();
	let immutable = if below_first_admitted {
		None
	} else {
		settings.immutable
	};

	for batch in batches {
		let snapshot: HashMap<CarryGroup<A>, CarryCoord<A>> = HashMap::new();
		let buckets = bucket_carry(aggregate, ctx, settings, batch);

		let mut earliest_affected: HashMap<CarryGroup<A>, CarryCoord<A>> = HashMap::new();
		for ((group, start), (span, legs)) in buckets {
			let meta = metas.entry(group.clone()).or_default();
			if matches!(meta.immutable_up_to, Some(s) if start <= s) {
				continue;
			}
			let snap_hw = snapshot.get(&group).copied();
			let tracked = meta.windows.contains_key(&start);
			let survives = snap_hw.is_none_or(|hw| start >= hw);
			if !tracked && !survives {
				continue;
			}
			let drop_adds = snap_hw.is_some_and(|hw| start < hw);
			let key = (group.clone(), start);
			let accumulator = accumulators
				.entry(key.clone())
				.or_insert_with(|| CountedAccumulator::new(aggregate.new_accumulator(settings)));
			let mut changed = false;
			for leg in legs {
				match leg {
					Leg::Add(c) => {
						if drop_adds {
							continue;
						}
						accumulator.add(one::<Contributions<A>>(c).slice());
						changed = true;
					}
					Leg::Remove(c) => {
						if accumulator.is_empty() {
							continue;
						}
						accumulator.remove(one::<Contributions<A>>(c).slice());
						changed = true;
					}
				}
			}
			if !changed {
				continue;
			}
			spans.insert(key, span);
			meta.windows.entry(start).or_insert(None);
			if meta.high_water.is_none_or(|hw| start > hw) {
				meta.high_water = Some(start);
			}
			let e = earliest_affected.entry(group).or_insert(start);
			if start < *e {
				*e = start;
			}
		}

		for (group, start) in earliest_affected {
			let meta = metas.get_mut(&group).expect("affected group has meta");
			let mut prev_carry: Option<A::Carry> = match meta.windows.range(..start).next_back() {
				Some((_, c)) => c.clone(),
				None => meta.immutable_carry.clone(),
			};
			let coords: Vec<CarryCoord<A>> = meta.windows.range(start..).map(|(c, _)| *c).collect();
			let mut emptied: Vec<CarryCoord<A>> = Vec::new();
			for coord in coords {
				let key = (group.clone(), coord);
				let span = *spans.get(&key).expect("span recorded for tracked window");
				let value = accumulators.get(&key).and_then(|a| a.finalize());
				match value.as_ref().and_then(|v| {
					CarryEmit::build_output(aggregate, &group, span, v, prev_carry.as_ref())
				}) {
					Some(out) => {
						let new_carry = value
							.as_ref()
							.and_then(|v| aggregate.carry_forward(v, prev_carry.as_ref()));
						last_visible.insert(key, out);
						*meta.windows.get_mut(&coord).expect("window entry present") =
							new_carry.clone();
						if new_carry.is_some() {
							prev_carry = new_carry;
						}
					}
					None => {
						last_visible.remove(&key);
						emptied.push(coord);
					}
				}
			}
			for coord in emptied {
				meta.windows.remove(&coord);
			}

			if let (Some(immutable), Some(hw)) = (immutable, meta.high_water) {
				while let Some((&first, carry_out)) = meta.windows.iter().next() {
					if hw.span_since(first) <= immutable {
						break;
					}
					let carry_out = carry_out.clone();
					meta.windows.remove(&first);
					meta.immutable_up_to = Some(first);
					meta.immutable_carry = carry_out;
					accumulators.remove(&(group.clone(), first));
					spans.remove(&(group.clone(), first));
				}
			}
		}
	}

	materialize_outputs(last_visible.into_values(), A::OUTPUT_COLUMNS, ctx.now(), output_key_columns)
}

pub fn rolling_top_k_accumulator_oracle<A, SK, R>(
	aggregate: &A,
	settings: &WindowSettings<ByDateTime>,
	ctx: &ChaosContext,
	batches: &[ChaosBatch],
	output_key_columns: &[String],
) -> MaterializedView
where
	A: Emit<Output = BTreeMap<SK, R>> + WindowedOperator<Coord = ByDateTime>,
	A::Accumulator: MergeAccumulator,
	SK: Ord,
	R: Row,
{
	let pane = rolling_pane::<A>(settings);
	let outputs: Vec<R> = rolling_windows(aggregate, settings, ctx, batches)
		.into_iter()
		.flat_map(|(group, panes)| {
			combine_rolling(aggregate, settings, pane, &group, &panes).unwrap_or_default().into_values()
		})
		.collect();
	materialize_outputs(outputs.into_iter(), A::OUTPUT_COLUMNS, ctx.now(), output_key_columns)
}
