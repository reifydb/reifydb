// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::column_block::ColumnStats;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};
use vortex_array::{
	VortexSessionExecute,
	aggregate_fn::{NumericalAggregateOpts, fns::min_max::min_max},
};
use vortex_session::VortexSession;

use crate::{
	block::{BlockData, ColumnChunks},
	error::vortex,
	scalar::to_value,
};

pub fn has_ordering(ty: &ValueType) -> bool {
	match ty {
		ValueType::Option(inner) => has_ordering(inner),
		ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_) => false,
		_ => true,
	}
}

pub fn block_stats(data: &BlockData, session: &VortexSession) -> Result<Vec<ColumnStats>, ValueError> {
	let mut stats = Vec::with_capacity(data.schema.len());
	for ((name, ty, _), chunks) in data.schema.iter().zip(&data.columns) {
		let (min, max) = if has_ordering(ty) {
			fold_min_max(name, chunks, session)?
		} else {
			(None, None)
		};
		stats.push(ColumnStats {
			column: name.clone(),
			min,
			max,
			none_count: none_count(chunks, session)? as u64,
		});
	}
	Ok(stats)
}

fn fold_min_max(
	name: &str,
	chunks: &ColumnChunks,
	session: &VortexSession,
) -> Result<(Option<Value>, Option<Value>), ValueError> {
	let mut ctx = session.create_execution_ctx();
	let mut min: Option<Value> = None;
	let mut max: Option<Value> = None;
	for chunk in &chunks.chunks {
		let Some(bounds) =
			min_max(chunk, &mut ctx, NumericalAggregateOpts::default()).map_err(vortex("block_stats"))?
		else {
			continue;
		};
		let chunk_min = to_value(session, name, chunks, bounds.min)?;
		let chunk_max = to_value(session, name, chunks, bounds.max)?;
		if min.as_ref().is_none_or(|current| chunk_min < *current) {
			min = Some(chunk_min);
		}
		if max.as_ref().is_none_or(|current| chunk_max > *current) {
			max = Some(chunk_max);
		}
	}
	Ok((min, max))
}

fn none_count(chunks: &ColumnChunks, session: &VortexSession) -> Result<usize, ValueError> {
	let mut ctx = session.create_execution_ctx();
	let mut total = 0;
	for chunk in &chunks.chunks {
		total += chunk.invalid_count(&mut ctx).map_err(vortex("block_stats"))?;
	}
	Ok(total)
}

#[cfg(test)]
mod tests;
