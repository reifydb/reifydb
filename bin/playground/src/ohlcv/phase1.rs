// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use reifydb::{
	Clock, ValueError,
	column::{
		block::BlockData,
		compress::{CompressionProfile, Compressor},
		device::BlockFileKey,
		native::{ColumnWriter, column_values},
		persist::serialize_block,
		session::new_session,
		store::ColumnStore,
	},
	value::value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	data::{Column, Dataset, RowRef, Variant, column, columns, day_of},
	profile_name,
	report::{ColumnTally, Row},
	solana::SolanaConfig,
	transform::{Derived, inverse},
};

pub struct Layout {
	pub name: &'static str,
	pub blocks: Vec<Vec<RowRef>>,
	pub with_pool: bool,
	pub with_rownum: bool,
}

pub fn equity_layouts(ds: &Dataset) -> (Layout, Layout) {
	let series = &ds.series[0];
	let one = Layout {
		name: "1 block",
		blocks: vec![(0..series.key.len()).map(|i| (0, i)).collect()],
		with_pool: false,
		with_rownum: false,
	};
	let daily = Layout {
		name: "390-row blocks",
		blocks: series.days.iter().map(|day| day.clone().map(|i| (0, i)).collect()).collect(),
		with_pool: false,
		with_rownum: false,
	};
	(one, daily)
}

pub fn solana_layouts(ds: &Dataset, cfg: &SolanaConfig) -> Vec<Layout> {
	let per_pool = ds
		.series
		.iter()
		.enumerate()
		.flat_map(|(s, series)| series.days.iter().map(move |day| day.clone().map(|i| (s, i)).collect()))
		.collect();
	let mut by_day: BTreeMap<u64, Vec<RowRef>> = BTreeMap::new();
	for (s, series) in ds.series.iter().enumerate() {
		for (i, &key) in series.key.iter().enumerate() {
			by_day.entry(day_of(cfg, key)).or_default().push((s, i));
		}
	}
	let clustered: Vec<Vec<RowRef>> = by_day.into_values().collect();
	let interleaved = clustered
		.iter()
		.map(|rows| {
			let mut rows = rows.clone();
			rows.sort_by_key(|&(s, i)| (ds.series[s].key[i], ds.series[s].pool));
			rows
		})
		.collect();
	vec![
		Layout {
			name: "L1 pool x day",
			blocks: per_pool,
			with_pool: false,
			with_rownum: false,
		},
		Layout {
			name: "L2 day, by slot",
			blocks: interleaved,
			with_pool: true,
			with_rownum: false,
		},
		Layout {
			name: "L3 day, by pool",
			blocks: clustered,
			with_pool: true,
			with_rownum: false,
		},
	]
}

fn i64s(values: &[Value]) -> Vec<i64> {
	values.iter()
		.map(|value| match value {
			Value::Int64(v) => *v,
			other => panic!("expected an int64 cell, got {other:?}"),
		})
		.collect()
}

fn u64s(values: &[Value]) -> Vec<u64> {
	values.iter()
		.map(|value| match value {
			Value::Uint64(v) => *v,
			other => panic!("expected a uint64 cell, got {other:?}"),
		})
		.collect()
}

fn by_name<'a>(names: &[String], columns: &'a [Vec<Value>], name: &str) -> &'a [Value] {
	&columns[names.iter().position(|n| n == name).expect("column present")]
}

fn verify_transform(
	ds: &Dataset,
	layout: &Layout,
	restored: &[Vec<Vec<Value>>],
	names: &[String],
) -> Result<(), String> {
	let mut derived: Vec<Derived> = ds
		.series
		.iter()
		.map(|s| {
			let n = s.key.len();
			Derived {
				close: vec![0; n],
				gap: vec![0; n],
				upper: vec![0; n],
				lower: vec![0; n],
			}
		})
		.collect();
	let mut seen: Vec<Vec<bool>> = ds.series.iter().map(|s| vec![false; s.key.len()]).collect();
	for (rows, arrays) in layout.blocks.iter().zip(restored) {
		let close = i64s(by_name(names, arrays, "close"));
		let gap = i64s(by_name(names, arrays, "gap"));
		let upper = u64s(by_name(names, arrays, "upper"));
		let lower = u64s(by_name(names, arrays, "lower"));
		for (j, &(s, i)) in rows.iter().enumerate() {
			if seen[s][i] {
				return Err(format!("row {s}/{i} stored twice"));
			}
			seen[s][i] = true;
			derived[s].close[i] = close[j];
			derived[s].gap[i] = gap[j];
			derived[s].upper[i] = upper[j];
			derived[s].lower[i] = lower[j];
		}
	}
	for (s, series) in ds.series.iter().enumerate() {
		if let Some(i) = seen[s].iter().position(|&v| !v) {
			return Err(format!("row {s}/{i} missing"));
		}
		let ohlc = inverse(&derived[s], &series.segments)?;
		if ohlc != series.ohlc {
			return Err(format!("inverse transform differs for series {}", series.pool));
		}
	}
	Ok(())
}

pub fn measure(ds: &Dataset, layout: &Layout, variant: Variant, profile: CompressionProfile) -> Result<Row, String> {
	let err = |e: ValueError| e.to_string();
	let session = new_session();
	let compressor = Compressor::with_profile(session.clone(), profile);
	let store = ColumnStore::memory().map_err(err)?;
	let mut tally = ColumnTally::default();
	let mut bytes = 0u64;
	let mut inputs: Vec<Vec<Column>> = Vec::with_capacity(layout.blocks.len());
	let mut names: Vec<String> = Vec::new();
	for (b, rows) in layout.blocks.iter().enumerate() {
		let mut cols = columns(ds, rows, variant, layout.with_pool);
		if layout.with_rownum {
			cols.push(column(
				"#rownum",
				ValueType::Uint64,
				rows.iter().map(|&(_, i)| Value::Uint64(i as u64 + 1)),
			));
		}
		names = cols.iter().map(|c| c.name.clone()).collect();
		let mut schema = Vec::with_capacity(cols.len());
		let mut chunks = Vec::with_capacity(cols.len());
		for col in &cols {
			let ty = col.value_type.clone();
			let field_type = FieldType::from(ty.clone());
			let mut writer = ColumnWriter::new(&field_type);
			for value in &col.values {
				writer.append_value(value.clone()).map_err(err)?;
			}
			let chunk = compressor.compress(ty.clone(), field_type, writer.finish()).map_err(err)?;
			let single = BlockData::new(
				Arc::new(vec![(col.name.clone(), ty.clone(), false)]),
				vec![chunk.clone()],
			);
			let single_bytes = serialize_block(&single, &session).map_err(err)?.len() as u64;
			tally.add(&col.name, single_bytes, chunk.chunks[0].encoding_id().to_string());
			schema.push((col.name.clone(), ty, false));
			chunks.push(chunk);
		}
		let data = BlockData::new(Arc::new(schema), chunks);
		bytes += serialize_block(&data, &session).map_err(err)?.len() as u64;
		store.write(
			&BlockFileKey {
				dir: 1,
				name: b as u64,
			},
			&data,
		)
		.map_err(err)?;
		inputs.push(cols);
	}

	let handles = (0..layout.blocks.len())
		.map(|b| {
			store.open(&BlockFileKey {
				dir: 1,
				name: b as u64,
			})
			.map_err(err)?
			.ok_or_else(|| format!("block {b} missing"))
		})
		.collect::<Result<Vec<_>, String>>()?;

	let mut restored: Vec<Vec<Vec<Value>>> = Vec::with_capacity(handles.len());
	let mut verified: Result<(), String> = Ok(());
	for (b, handle) in handles.iter().enumerate() {
		let data = handle.read(None).map_err(err)?;
		let mut arrays = Vec::with_capacity(data.columns.len());
		for ((name, _, _), column) in data.schema.iter().zip(&data.columns) {
			if column.chunks.len() != 1 {
				verified = Err(format!("block {b} column {name} has {} chunks", column.chunks.len()));
			}
			arrays.push(column_values(&column.chunks[0], &column.field_type, &session).map_err(err)?);
		}
		for (input, values) in inputs[b].iter().zip(&arrays) {
			if verified.is_ok() && input.values != *values {
				verified = Err(format!("block {b} column {} differs after read-back", input.name));
			}
		}
		restored.push(arrays);
	}
	if verified.is_ok() && variant == Variant::Derived {
		verified = verify_transform(ds, layout, &restored, &names);
	}
	drop(restored);
	drop(inputs);

	let clock = Clock::Real;
	let mut best = f64::MAX;
	for _ in 0..5 {
		let start = clock.instant();
		for handle in &handles {
			let data = handle.read(None).map_err(err)?;
			for column in &data.columns {
				for chunk in &column.chunks {
					column_values(chunk, &column.field_type, &session).map_err(err)?;
				}
			}
		}
		best = best.min(start.elapsed().as_secs_f64());
	}

	let rows: usize = layout.blocks.iter().map(Vec::len).sum();
	Ok(Row {
		phase: "1",
		dataset: ds.name.to_string(),
		layout: layout.name.to_string(),
		columns: variant.label().to_string(),
		profile: profile_name(profile).to_string(),
		blocks: layout.blocks.len(),
		rows,
		bytes,
		system_bytes: None,
		decode_mbps: Some(rows as f64 * 48.0 / best / 1e6),
		verified: match verified {
			Ok(()) => "yes".to_string(),
			Err(e) => format!("NO: {e}"),
		},
		per_column: tally.finish(&names),
	})
}
