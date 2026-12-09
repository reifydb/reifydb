// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	num::NonZeroU64,
};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::object::ObjectId,
		change::{Change, Diff},
	},
	internal_err,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, partition::ScanPartitions, system_columns::SystemColumn},
};

#[cfg(any(test, feature = "testing"))]
pub mod testing;

const LIVE_SYSTEM_COLUMNS: [SystemColumn; 5] = [
	SystemColumn::RowNumbers,
	SystemColumn::CreatedAt,
	SystemColumn::UpdatedAt,
	SystemColumn::Time,
	SystemColumn::Sequence,
];

pub trait Scan {
	fn version(&self) -> CommitVersion;

	fn open(&mut self, source: ObjectId, batch_size: NonZeroU64) -> Result<(), ValueError>;

	fn open_partition(
		&mut self,
		source: ObjectId,
		_partitions: ScanPartitions,
		batch_size: NonZeroU64,
	) -> Result<(), ValueError> {
		self.open(source, batch_size)
	}

	fn next(&mut self) -> Result<Option<(RowLayout, Vec<Row>)>, ValueError>;
}

pub fn backfill<S: Scan>(
	scan: &mut S,
	sources: &BTreeSet<ObjectId>,
	batch_size: NonZeroU64,
	consume: impl FnMut(&mut S, Change, &RowLayout) -> Result<(), ValueError>,
) -> Result<(), ValueError> {
	let sources = sources.iter().map(|&source| (source, ScanPartitions::All)).collect();
	backfill_partitioned(scan, &sources, batch_size, consume)
}

pub fn backfill_partitioned<S: Scan>(
	scan: &mut S,
	sources: &BTreeMap<ObjectId, ScanPartitions>,
	batch_size: NonZeroU64,
	mut consume: impl FnMut(&mut S, Change, &RowLayout) -> Result<(), ValueError>,
) -> Result<(), ValueError> {
	let version = ChangeVersion::from(scan.version());
	for (&source, partitions) in sources {
		if matches!(partitions, ScanPartitions::Nothing)
			|| matches!(partitions, ScanPartitions::Many(listed) if listed.is_empty())
		{
			continue;
		}
		scan.open_partition(source, partitions.clone(), batch_size)?;
		while let Some((layout, rows)) = scan.next()? {
			if rows.is_empty() {
				continue;
			}
			let change = snapshot_change(source, version, &layout, rows)?;
			consume(scan, change, &layout)?;
		}
	}
	Ok(())
}

fn snapshot_change(
	source: ObjectId,
	version: ChangeVersion,
	layout: &RowLayout,
	rows: Vec<Row>,
) -> Result<Change, ValueError> {
	let Some(changed_at) = latest_updated_at(layout, &rows)? else {
		return internal_err!(
			"snapshot chunk of {} rows from {:?} has no updated_at stamps",
			rows.len(),
			source
		);
	};
	let dropped: Vec<usize> = layout
		.columns()
		.iter()
		.enumerate()
		.filter(|(_, column)| {
			SystemColumn::from_name(&column.name)
				.is_some_and(|system| !LIVE_SYSTEM_COLUMNS.contains(&system))
		})
		.map(|(index, _)| index)
		.collect();
	let post: Vec<Row> = match dropped.is_empty() {
		true => rows,
		false => rows
			.into_iter()
			.map(|row| {
				let mut values = layout.values(&row);
				for &index in &dropped {
					values[index] = Value::none_of(values[index].get_type());
				}
				Row::new(Default::default(), values)
			})
			.collect(),
	};
	Ok(Change::from_object(source, version, vec![Diff::insert(post)], changed_at))
}

fn latest_updated_at(layout: &RowLayout, rows: &[Row]) -> Result<Option<DateTime>, ValueError> {
	let Some(column) = layout.columns().iter().find(|column| column.name == SystemColumn::UpdatedAt.name()) else {
		return Ok(None);
	};
	let mut latest: Option<DateTime> = None;
	for (index, row) in rows.iter().enumerate() {
		match row.value(column.slot) {
			Value::DateTime(at) => latest = Some(latest.map_or(at, |known| known.max(at))),
			other => {
				return internal_err!(
					"snapshot row {} holds {:?} in {} instead of a datetime",
					index,
					other,
					SystemColumn::UpdatedAt.name()
				);
			}
		}
	}
	Ok(latest)
}
