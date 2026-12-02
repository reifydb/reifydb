// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, slice};

use reifydb_core::value::batch::encoded::from_encoded_bytes;
use reifydb_flow_async::window::{settings::WindowSettings, span::WindowSpan};
use reifydb_sdk::flow::operator::{view::in_process::InProcessColumnsView, windowed::operator::WindowedOperator};
use reifydb_testing_chaos::operator::event::{ChaosBatch, Row as CoreRow};

use crate::chaos::{
	accumulator_oracle::{
		CarryBuckets, CarryContribution, CarryCoord, CarryGroup, Leg, rolling::fan_out, with_oracle_ctx,
	},
	context::ChaosContext,
};

pub(crate) fn bucket_carry<A>(
	aggregate: &A,
	chaos: &ChaosContext,
	settings: &WindowSettings<A::Coord>,
	batch: &ChaosBatch,
) -> CarryBuckets<A>
where
	A: WindowedOperator,
{
	let mut buckets: CarryBuckets<A> = BTreeMap::new();
	fan_out(batch, |row, is_add| push_carry(aggregate, chaos, settings, row, is_add, &mut buckets));
	buckets
}

fn push_carry<A>(
	aggregate: &A,
	chaos: &ChaosContext,
	settings: &WindowSettings<A::Coord>,
	row: &CoreRow,
	is_add: bool,
	buckets: &mut CarryBuckets<A>,
) where
	A: WindowedOperator,
{
	if let Some((group, coord, contribution)) = extract_carry(aggregate, chaos, row) {
		let span = WindowSpan::for_coord(coord, settings.fixed_size());
		let leg = if is_add {
			Leg::Add(contribution)
		} else {
			Leg::Remove(contribution)
		};
		buckets.entry((group, span.start)).or_insert_with(|| (span, Vec::new())).1.push(leg);
	}
}

#[allow(clippy::type_complexity)]
fn extract_carry<A>(
	aggregate: &A,
	chaos: &ChaosContext,
	row: &CoreRow,
) -> Option<(CarryGroup<A>, CarryCoord<A>, CarryContribution<A>)>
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
