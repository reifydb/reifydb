// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, iter::repeat_n, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_codec::row::{
	bytes::EncodedBytes, envelope::Envelope, pod::EncodedPodRow, shape::fingerprint::RowShapeFingerprint,
};
use reifydb_core::{
	internal,
	value::{
		batch::{batch, combine::concat_columns, encoded::from_encoded_slices},
		column::{builder::ColumnBuilder, push::Push},
	},
};
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::ColumnView,
		container::temporal_array::datetime_array,
		datetime::DateTime,
		row_number::RowNumber,
		system_columns::{SystemColumn, column_view, stamp_system_columns, system_column, user_columns},
		value_type::{ValueType, field::from_field},
	},
};
use tracing::instrument;

use crate::operator::{
	host::HostContext,
	join::{state::JoinSide, store::Store},
	row_times, time_column,
};

#[instrument(name = "flow::operator::join::decode_run", level = "trace", skip_all, fields(rows = bytes_slice.len()))]
pub(crate) fn decode_run(
	host: &mut dyn HostContext,
	store: &Store,
	fingerprint: RowShapeFingerprint,
	ids: &[RowNumber],
	bytes_slice: &[EncodedBytes],
) -> Result<RecordBatch, ValueError> {
	let shape = store
		.get_row_shape(host, fingerprint)?
		.ok_or_else(|| ValueError(Box::new(internal!("Row shape not found in store"))))?;
	let mut envelopes: Vec<&Envelope> = Vec::with_capacity(bytes_slice.len());
	for bytes in bytes_slice {
		envelopes.push(Envelope::try_view(EncodedPodRow::view(bytes))?);
	}
	let bodies: Vec<&[u8]> = envelopes.iter().map(|envelope| envelope.body()).collect();

	let mut decoded = from_encoded_slices(&shape, ids, &bodies)?;
	let stamps: Vec<(SystemColumn, Option<ArrayRef>)> = match store.side() {
		JoinSide::Left => vec![
			(
				SystemColumn::Partitions,
				left_stamps(&envelopes, SystemColumn::Partitions, |envelope| {
					envelope.partition().map(|partition| partition.0)
				}),
			),
			(
				SystemColumn::CreatedAt,
				left_stamps(&envelopes, SystemColumn::CreatedAt, |envelope| envelope.created_at()),
			),
			(
				SystemColumn::UpdatedAt,
				left_stamps(&envelopes, SystemColumn::UpdatedAt, |envelope| envelope.updated_at()),
			),
			(SystemColumn::Time, left_stamps(&envelopes, SystemColumn::Time, |envelope| envelope.time())),
			(
				SystemColumn::CommitVersion,
				left_stamps(&envelopes, SystemColumn::CommitVersion, |envelope| {
					envelope.commit_version()
				}),
			),
		],
		JoinSide::Right => {
			let instants: Vec<DateTime> = envelopes
				.iter()
				.map(|envelope| envelope.time().or_else(|| envelope.created_at()).unwrap_or_default())
				.collect();
			let instants: ArrayRef = Arc::new(datetime_array(instants));
			let time = envelopes
				.iter()
				.any(|envelope| envelope.time().is_some())
				.then(|| time_column(envelopes.iter().map(|envelope| envelope.time())));
			vec![
				(SystemColumn::CreatedAt, Some(instants.clone())),
				(SystemColumn::UpdatedAt, Some(instants)),
				(SystemColumn::Time, time),
			]
		}
	};
	decoded = stamp_system_columns(
		decoded,
		stamps.into_iter().filter_map(|(column, array)| array.map(|array| (column, array))).collect(),
	)?;

	Ok(decoded)
}

fn left_stamps<T: Debug>(
	envelopes: &[&Envelope],
	column: SystemColumn,
	read: impl Fn(&Envelope) -> Option<T>,
) -> Option<ArrayRef>
where
	ColumnBuilder: Push<T>,
{
	let stamps: Vec<T> = envelopes.iter().filter_map(|envelope| read(envelope)).collect();
	assert_all_or_none(column, stamps.len(), envelopes.len());
	if stamps.is_empty() {
		return None;
	}
	let mut builder = ColumnBuilder::with_capacity(column.ty(), stamps.len());
	for stamp in stamps {
		builder.push(stamp);
	}
	Some(builder.finish(column.name()).1)
}

pub(crate) fn refuse_partial_stamps(columns: &RecordBatch, column: SystemColumn) -> Result<(), ValueError> {
	let Some(array) = columns.column_by_name(column.name()) else {
		return Ok(());
	};
	let nones = array.logical_null_count();
	if nones == 0 || nones == array.len() {
		return Ok(());
	}
	Err(ValueError(Box::new(internal!(
		"{} of {} left rows have no {} stamp; a join side must stamp all of its rows or none",
		nones,
		array.len(),
		column.name()
	))))
}

fn assert_all_or_none(column: SystemColumn, stamps: usize, rows: usize) {
	assert!(
		stamps == 0 || stamps == rows,
		"{rows} stored left rows hold {stamps} {} stamps; a join side must stamp all of its rows or none",
		column.name()
	);
}

fn concatenates(target: &ValueType, view: &ColumnView) -> bool {
	let base = view.base_type();
	base == *target.inner_type()
		&& !matches!(
			base,
			ValueType::Any
				| ValueType::Tuple(_) | ValueType::List(_)
				| ValueType::Record(_) | ValueType::Digest { .. }
		)
}

#[instrument(name = "flow::operator::join::merge_runs", level = "trace", skip_all, fields(runs = runs.len()))]
pub(crate) fn merge_runs(runs: Vec<RecordBatch>, side: JoinSide) -> Result<RecordBatch, ValueError> {
	let mut names: Vec<String> = Vec::new();
	for run in &runs {
		for (field, _) in user_columns(run) {
			if !names.contains(field.name()) {
				names.push(field.name().clone());
			}
		}
	}

	let total: usize = runs.iter().map(|run| run.num_rows()).sum();
	let mut result_columns: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(names.len());
	for name in &names {
		let views: Vec<Option<ColumnView>> =
			runs.iter().map(|run| column_view(run, name)).collect::<Result<_, ValueError>>()?;
		let target_type = views.iter().flatten().next().map(ColumnView::get_type).unwrap_or(ValueType::Any);
		let mut buf = ColumnBuilder::with_capacity(target_type.clone(), total);
		let dictionary = runs
			.iter()
			.find_map(|run| {
				user_columns(run)
					.find(|(field, _)| field.name() == name)
					.map(|(field, _)| field.clone())
			})
			.map(|field| from_field(&field))
			.transpose()?
			.and_then(|field_type| field_type.dictionary_id);
		if let Some(dictionary) = dictionary {
			buf.set_dictionary_id(dictionary);
		}
		for (run, view) in runs.iter().zip(&views) {
			match view {
				Some(view) if concatenates(&target_type, view) => buf.append_values(view)?,
				Some(view) => {
					for row_idx in 0..run.num_rows() {
						buf.push_value(view.get_value(row_idx));
					}
				}
				None => {
					for _ in 0..run.num_rows() {
						buf.push_none();
					}
				}
			}
		}
		result_columns.push(buf.finish(name));
	}
	let mut stamps: Vec<(SystemColumn, ArrayRef)> = Vec::new();

	for column in SystemColumn::ALL {
		if column == SystemColumn::Time {
			continue;
		}
		let parts: Vec<(FieldRef, ArrayRef)> = runs
			.iter()
			.filter_map(|run| {
				let index = run.schema_ref().index_of(column.name()).ok()?;
				Some((run.schema_ref().fields()[index].clone(), run.column(index).clone()))
			})
			.collect();
		if side == JoinSide::Left && column != SystemColumn::RowNumbers {
			let stamps: usize = runs
				.iter()
				.filter(|run| system_column(run, column).is_some())
				.map(|run| run.num_rows())
				.sum();
			assert_all_or_none(column, stamps, total);
		}
		if parts.is_empty() {
			continue;
		}
		stamps.push((column, concat_columns(&parts)?.1));
	}

	let mut times: Vec<Option<DateTime>> = Vec::with_capacity(total);
	for run in &runs {
		let run_times = row_times(run)?;
		match run_times.is_empty() {
			true => times.extend(repeat_n(None, run.num_rows())),
			false => times.extend(run_times),
		}
	}
	let timed = times.iter().filter(|time| time.is_some()).count();
	if side == JoinSide::Left {
		assert_all_or_none(SystemColumn::Time, timed, total);
	}
	if timed > 0 {
		stamps.push((SystemColumn::Time, time_column(times)));
	}

	stamp_system_columns(batch(result_columns)?, stamps)
}

#[instrument(name = "flow::operator::join::columns_from_block", level = "trace", skip_all, fields(rows = block.len()))]
pub(crate) fn columns_from_block(
	host: &mut dyn HostContext,
	store: &Store,
	block: Vec<(RowNumber, EncodedBytes)>,
) -> Result<RecordBatch, ValueError> {
	let runs = decode_runs(host, store, block)?;
	if runs.len() == 1 {
		return Ok(runs.into_iter().next().unwrap());
	}
	merge_runs(runs, store.side())
}

pub(crate) fn decode_runs(
	host: &mut dyn HostContext,
	store: &Store,
	block: Vec<(RowNumber, EncodedBytes)>,
) -> Result<Vec<RecordBatch>, ValueError> {
	let mut runs: Vec<RecordBatch> = Vec::new();
	let mut run_fingerprint: Option<RowShapeFingerprint> = None;
	let mut run_ids: Vec<RowNumber> = Vec::new();
	let mut run: Vec<EncodedBytes> = Vec::new();

	for (id, row) in block {
		let fingerprint = Envelope::try_view(EncodedPodRow::view(&row))?.fingerprint().ok_or_else(|| {
			ValueError(Box::new(internal!("Join state row carries no shape fingerprint")))
		})?;
		if run_fingerprint.is_some_and(|current| current != fingerprint) {
			runs.push(decode_run(host, store, run_fingerprint.unwrap(), &run_ids, &run)?);
			run_ids.clear();
			run.clear();
		}
		run_fingerprint = Some(fingerprint);
		run_ids.push(id);
		run.push(row);
	}
	if let Some(fingerprint) = run_fingerprint {
		runs.push(decode_run(host, store, fingerprint, &run_ids, &run)?);
	}
	Ok(runs)
}
