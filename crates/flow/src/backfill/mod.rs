// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, VecDeque},
	num::NonZeroU64,
	ops::ControlFlow,
};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::object::ObjectId,
		change::{Change, Diff},
	},
	internal_err,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, partition::ScanPartitions, system_columns::SystemColumn},
};

#[cfg(any(test, feature = "testing"))]
pub mod testing;

const LIVE_SYSTEM_COLUMNS: [SystemColumn; 3] = [SystemColumn::RowNumbers, SystemColumn::Time, SystemColumn::Sequence];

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
	mut consume: impl FnMut(&mut S, Change, &RowLayout) -> Result<(), ValueError>,
) -> Result<(), ValueError> {
	let sources = sources.iter().map(|&source| (source, ScanPartitions::All)).collect();
	backfill_partitioned(scan, &sources, batch_size, |scan, change, layout| {
		consume(scan, change, layout).map(ControlFlow::Continue)
	})
}

pub fn backfill_partitioned<S: Scan>(
	scan: &mut S,
	sources: &BTreeMap<ObjectId, ScanPartitions>,
	batch_size: NonZeroU64,
	mut consume: impl FnMut(&mut S, Change, &RowLayout) -> Result<ControlFlow<()>, ValueError>,
) -> Result<(), ValueError> {
	let mut sources = ScanSources::new(sources.iter().map(|(source, partitions)| (*source, partitions.clone())));
	while let Some((changes, layout)) = sources.next_change(scan, batch_size)? {
		for change in changes {
			if consume(scan, change, &layout)?.is_break() {
				return Ok(());
			}
		}
	}
	Ok(())
}

pub struct ScanSources {
	pending: VecDeque<(ObjectId, ScanPartitions)>,
	current: Option<ObjectId>,
}

impl ScanSources {
	pub fn new(sources: impl IntoIterator<Item = (ObjectId, ScanPartitions)>) -> Self {
		Self {
			pending: sources.into_iter().collect(),
			current: None,
		}
	}

	pub fn next_change<S: Scan>(
		&mut self,
		scan: &mut S,
		batch_size: NonZeroU64,
	) -> Result<Option<(Vec<Change>, RowLayout)>, ValueError> {
		let version = ChangeVersion::from(scan.version());
		loop {
			let Some(source) = self.current else {
				let Some((source, partitions)) = self.pending.pop_front() else {
					return Ok(None);
				};
				if matches!(partitions, ScanPartitions::Nothing)
					|| matches!(&partitions, ScanPartitions::Many(listed) if listed.is_empty())
				{
					continue;
				}
				scan.open_partition(source, partitions, batch_size)?;
				self.current = Some(source);
				continue;
			};
			match scan.next()? {
				None => self.current = None,
				Some((_, rows)) if rows.is_empty() => {}
				Some((layout, rows)) => {
					let changes = snapshot_change(source, version, &layout, rows)?;
					return Ok(Some((changes, layout)));
				}
			}
		}
	}
}

fn snapshot_change(
	source: ObjectId,
	version: ChangeVersion,
	layout: &RowLayout,
	rows: Vec<Row>,
) -> Result<Vec<Change>, ValueError> {
	let Some(time) = layout
		.columns()
		.iter()
		.find(|column| column.name == SystemColumn::Time.name())
		.map(|column| column.slot)
	else {
		return internal_err!(
			"snapshot chunk of {} rows from {:?} has no {}",
			rows.len(),
			source,
			SystemColumn::Time.name()
		);
	};
	let mut times = Vec::with_capacity(rows.len());
	for (index, row) in rows.iter().enumerate() {
		match row.value(time) {
			Value::DateTime(at) => times.push(at),
			other => {
				return internal_err!(
					"snapshot row {} holds {:?} in {} instead of a datetime",
					index,
					other,
					SystemColumn::Time.name()
				);
			}
		}
	}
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
	let mut changes = Vec::new();
	let mut start = 0;
	for end in 1..=post.len() {
		if end == post.len() || times[end] != times[start] {
			let run: Vec<Row> = post[start..end].to_vec();
			changes.push(Change::from_object(source, version, vec![Diff::insert(run)], times[start]));
			start = end;
		}
	}
	Ok(changes)
}
