// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	slice,
};

use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
	value::batch::encoded::from_encoded_bytes,
};
use reifydb_flow_async::window::{
	accumulator::{Contributions as _, CountedAccumulator, WindowAccumulator, one},
	settings::WindowSettings,
	span::WindowSpan,
};
use reifydb_routine_abi::value_call::split_batch;
use reifydb_sdk::flow::operator::{
	column::{row::Row, sink::in_process::InProcessRowSink},
	view::in_process::InProcessColumnsView,
	windowed::operator::{Contribution, Contributions, WindowedOperator},
};
use reifydb_testing_chaos::operator::{event::Row as CoreRow, view::MaterializedView};
use reifydb_value::value::{datetime::DateTime, row_number::RowNumber};

use crate::chaos::{
	accumulator_oracle::{Counted, Group, TumblingCoord, WindowKey, with_oracle_ctx},
	context::ChaosContext,
	materialize::materialize_history,
};

#[allow(clippy::type_complexity, clippy::too_many_arguments)]
pub(crate) fn apply_leg<A>(
	aggregate: &A,
	chaos: &ChaosContext,
	settings: &WindowSettings<A::Coord>,
	row: &CoreRow,
	is_add: bool,
	snapshot: &HashMap<Group<A>, TumblingCoord<A>>,
	accumulators: &mut HashMap<WindowKey<A>, Counted<A>>,
	spans: &mut HashMap<WindowKey<A>, WindowSpan<TumblingCoord<A>>>,
	touched: &mut BTreeSet<WindowKey<A>>,
) where
	A: WindowedOperator,
{
	let Some((group, coord, contribution)) = extract_one(aggregate, chaos, row) else {
		return;
	};
	let span = WindowSpan::for_coord(coord, settings.fixed_size());
	let key = (group, span.start);
	if is_add {
		let survives = snapshot.get(&key.0).is_none_or(|hw| span.start >= *hw);
		if !survives {
			return;
		}
		spans.insert(key.clone(), span);
		let accumulator = accumulators
			.entry(key.clone())
			.or_insert_with(|| CountedAccumulator::new(aggregate.new_accumulator(settings)));
		accumulator.add(one::<Contributions<A>>(contribution).slice());
		touched.insert(key);
	} else if let Some(accumulator) = accumulators.get_mut(&key)
		&& !accumulator.is_empty()
	{
		let survives = snapshot.get(&key.0).is_none_or(|hw| span.start >= *hw);
		if !survives {
			return;
		}
		accumulator.remove(one::<Contributions<A>>(contribution).slice());
		spans.insert(key.clone(), span);
		touched.insert(key);
	}
}

#[allow(clippy::type_complexity)]
fn extract_one<A>(
	aggregate: &A,
	chaos: &ChaosContext,
	row: &CoreRow,
) -> Option<(Group<A>, TumblingCoord<A>, Contribution<A>)>
where
	A: WindowedOperator,
{
	let columns = from_encoded_bytes(&row.shape, &[row.number], slice::from_ref(&row.encoded))
		.unwrap_or_else(|err| panic!("oracle row batch failed: {err}"));
	let view = InProcessColumnsView::new(&columns);
	let coord = aggregate
		.coord(&view, &[0])
		.unwrap_or_else(|err| panic!("oracle coord read failed: {err}"))
		.pop()
		.flatten()?;
	let (group, contribution) = with_oracle_ctx(chaos, |ctx| aggregate.extract(ctx, &view, &[0]))
		.unwrap_or_else(|err| panic!("oracle extract read failed: {err}"))
		.pop()
		.flatten()?;
	Some((group, coord, contribution))
}

pub(crate) fn materialize_outputs<O: Row>(
	outputs: impl Iterator<Item = O>,
	now: DateTime,
	output_key_columns: &[String],
) -> MaterializedView {
	let mut sink = InProcessRowSink::new(<O as Row>::COLUMNS, 0).expect("output sink");
	let mut row_numbers: Vec<RowNumber> = Vec::new();
	let mut count = 0u64;
	for output in outputs {
		output.encode_into(&mut sink).expect("encode output");
		count += 1;
		row_numbers.push(RowNumber(count));
	}
	if count == 0 {
		return MaterializedView::empty();
	}
	let times = vec![now; row_numbers.len()];
	let columns = sink.finish(row_numbers, &times).expect("finish sink");
	let (layout, rows) = split_batch(&columns).expect("split sink batch");
	let change =
		Change::from_flow(OperatorId(0), ChangeVersion::from(CommitVersion(0)), vec![Diff::insert(rows)], now);
	materialize_history(&[change], Some(&layout), output_key_columns)
}
