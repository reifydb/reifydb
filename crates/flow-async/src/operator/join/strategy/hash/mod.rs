// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, fmt::Debug, iter::repeat_n, slice::from_ref, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::FieldRef;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	envelope::{Envelope, EnvelopeBuilder},
	pod::{EncodedPodRow, EncodedPodRowBuilder},
	shape::{RowFamily, RowShape, RowShapeField, fingerprint::RowShapeFingerprint},
};
use reifydb_core::{
	interface::{catalog::config::ConfigKey, change::Diff},
	internal,
	key::operator::state::GroupId,
	value::{
		batch::{batch, concat_columns, from_encoded_slices, take_rows},
		column::{builder::ColumnBuilder, push::Push},
	},
};
use reifydb_flow::error::FlowSinkError;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{
		column_view::{ColumnView, ViewData},
		constraint::TypeConstraint,
		container::temporal_array::datetime_array,
		datetime::DateTime,
		partition::Partition,
		row_number::RowNumber,
		system_columns::{
			SystemColumn, column_view, require_row_numbers, stamp_system_columns, system_column,
			user_columns,
		},
		value_type::{ValueType, field::from_field},
	},
};
use tracing::{Span, instrument};

use crate::operator::{
	host::HostContext,
	join::{Identity, operator::JoinOperator, state::JoinSide, store::Store},
	row_times, time_column,
};

pub(crate) fn build_shape(host: &mut dyn HostContext, columns: &RecordBatch) -> Result<RowShape, ValueError> {
	let mut fields: Vec<RowShapeField> = Vec::with_capacity(columns.num_columns());
	for (field, array) in user_columns(columns) {
		let view = ColumnView::try_from((array, field.as_ref()))?;
		let constraint = match &view.data {
			ViewData::DictionaryId {
				dictionary_id: Some(id),
				..
			} => {
				let dictionary = host.dictionary(*id)?.ok_or_else(|| {
					ValueError::from(FlowSinkError::DictionaryNotFound {
						dictionary_id: format!("{:?}", id),
						column: field.name().clone(),
					})
				})?;
				TypeConstraint::dictionary(*id, dictionary.id_type)
			}
			_ => TypeConstraint::unconstrained(view.get_type()),
		};
		fields.push(RowShapeField::new(field.name().clone(), constraint));
	}
	Ok(RowShape::new(RowFamily::Pod, fields))
}

pub(crate) struct JoinRows {
	columns: RecordBatch,
	side: JoinSide,
	batch_time: DateTime,
	encoded: Option<EncodedRows>,
	held: HashMap<RowNumber, bool>,
}

impl JoinRows {
	pub(crate) fn new(columns: &RecordBatch, side: JoinSide, batch_time: DateTime) -> Self {
		Self {
			columns: columns.clone(),
			side,
			batch_time,
			encoded: None,
			held: HashMap::new(),
		}
	}

	pub(crate) fn hold(&mut self, held: HashMap<RowNumber, bool>) {
		self.held = held;
	}

	pub(crate) fn encoded(
		&mut self,
		host: &mut dyn HostContext,
		store: &Store,
	) -> Result<&EncodedRows, ValueError> {
		let encoded = match self.encoded.take() {
			Some(encoded) => encoded,
			None => {
				let shape = build_shape(host, &self.columns)?;
				store.set_row_shape(host, &shape)?;
				let numbers = require_row_numbers(&self.columns)?.to_vec();
				let rows = encode_rows(&shape, &self.columns, self.side, self.batch_time)?;
				EncodedRows {
					numbers,
					rows,
				}
			}
		};
		Ok(self.encoded.insert(encoded))
	}

	pub(crate) fn stored_right_columns(&self, indices: &[usize]) -> Result<RecordBatch, ValueError> {
		let taken = take_rows(&self.columns, indices)?;
		let times = row_times(&taken)?;
		let times: Vec<Option<DateTime>> =
			(0..indices.len()).map(|row| times.get(row).copied().flatten()).collect();
		let instants: ArrayRef = Arc::new(datetime_array(
			times.iter().map(|time| time.unwrap_or(self.batch_time)).collect::<Vec<_>>(),
		));
		let numbers: ArrayRef = Arc::new(UInt64Array::from_iter_values(
			require_row_numbers(&taken)?.iter().map(|number| number.value()),
		));
		let user = user_columns(&taken).map(|(field, array)| (field.clone(), array.clone())).collect();
		stamp_system_columns(
			batch(user)?,
			vec![
				(SystemColumn::RowNumbers, numbers),
				(SystemColumn::CreatedAt, instants.clone()),
				(SystemColumn::UpdatedAt, instants),
			],
		)
	}
}

pub(crate) struct EncodedRows {
	numbers: Vec<RowNumber>,
	rows: Vec<EncodedPodRow>,
}

impl EncodedRows {
	pub(crate) fn row(&self, index: usize) -> &EncodedPodRow {
		&self.rows[index]
	}

	pub(crate) fn number(&self, index: usize) -> RowNumber {
		self.numbers[index]
	}
}

fn encode_rows(
	shape: &RowShape,
	columns: &RecordBatch,
	side: JoinSide,
	batch_time: DateTime,
) -> Result<Vec<EncodedPodRow>, ValueError> {
	let views: Vec<ColumnView> = user_columns(columns)
		.map(|(field, array)| ColumnView::try_from((array, field.as_ref())))
		.collect::<Result<_, ValueError>>()?;
	let mut bodies: Vec<EncodedPodRowBuilder> = (0..columns.num_rows()).map(|_| shape.allocate_pod()).collect();
	shape.write_columns(&mut bodies, &views)?;
	let stamps = Stamps::of(columns, side)?;
	let base = EnvelopeBuilder::new().fingerprint(shape.fingerprint());
	bodies.into_iter()
		.enumerate()
		.map(|(row, body)| Ok(stamps.stamp(base, row, batch_time)?.build(body.freeze().as_slice())))
		.collect()
}

enum Stamps<'a> {
	Left {
		created_at: Option<ColumnView<'a>>,
		updated_at: Option<ColumnView<'a>>,
		time: Option<ColumnView<'a>>,
		commit_version: Option<ColumnView<'a>>,
		partition: Option<ColumnView<'a>>,
	},
	Right {
		time: Option<ColumnView<'a>>,
	},
}

impl<'a> Stamps<'a> {
	fn of(columns: &'a RecordBatch, side: JoinSide) -> Result<Self, ValueError> {
		Ok(match side {
			JoinSide::Left => {
				for column in [
					SystemColumn::CreatedAt,
					SystemColumn::UpdatedAt,
					SystemColumn::Time,
					SystemColumn::CommitVersion,
					SystemColumn::Partitions,
				] {
					refuse_partial_stamps(columns, column)?;
				}
				Stamps::Left {
					created_at: column_view(columns, SystemColumn::CreatedAt.name())?,
					updated_at: column_view(columns, SystemColumn::UpdatedAt.name())?,
					time: column_view(columns, SystemColumn::Time.name())?,
					commit_version: column_view(columns, SystemColumn::CommitVersion.name())?,
					partition: column_view(columns, SystemColumn::Partitions.name())?,
				}
			}
			JoinSide::Right => Stamps::Right {
				time: column_view(columns, SystemColumn::Time.name())?,
			},
		})
	}

	fn stamp(
		&self,
		mut envelope: EnvelopeBuilder,
		row: usize,
		batch_time: DateTime,
	) -> Result<EnvelopeBuilder, ValueError> {
		match self {
			Stamps::Left {
				created_at,
				updated_at,
				time,
				commit_version,
				partition,
			} => {
				if let Some(view) = created_at
					&& let Some(created_at) = view.get_as::<DateTime>(row)?
				{
					envelope = envelope.created_at(created_at);
				}
				if let Some(view) = updated_at
					&& let Some(updated_at) = view.get_as::<DateTime>(row)?
				{
					envelope = envelope.updated_at(updated_at);
				}
				if let Some(view) = time
					&& let Some(time) = view.get_as::<DateTime>(row)?
				{
					envelope = envelope.time(time);
				}
				if let Some(view) = commit_version
					&& let Some(commit_version) = view.get_as::<u64>(row)?
				{
					envelope = envelope.commit_version(commit_version);
				}
				if let Some(view) = partition
					&& let Some(partition) = view.get_as::<u128>(row)?
				{
					envelope = envelope.partition(Partition(partition));
				}
				Ok(envelope)
			}
			Stamps::Right {
				time,
			} => {
				let time = match time {
					Some(view) => view.get_as::<DateTime>(row)?,
					None => None,
				};
				Ok(match time {
					Some(time) => envelope.time(time),
					None => envelope.created_at(batch_time),
				})
			}
		}
	}
}

#[instrument(name = "flow::operator::join::add_state_entry", level = "trace", skip_all)]
pub(crate) fn add_to_state_entry_batch(
	host: &mut dyn HostContext,
	store: &Store,
	key_hash: &Hash128,
	rows: &mut JoinRows,
	indices: &[usize],
) -> Result<(), ValueError> {
	if indices.is_empty() {
		return Ok(());
	}
	let encoded = rows.encoded(host, store)?;
	let group = store.group_of(key_hash);
	let batch = indices.iter().map(|&idx| (group, encoded.number(idx), encoded.row(idx).clone())).collect();
	store.write_rows(host, batch)
}

pub(crate) struct EntryUpdate {
	group: GroupId,
}

pub(crate) fn prepare_entry_update(
	host: &mut dyn HostContext,
	store: &Store,
	key_hash: &Hash128,
	rows: &mut JoinRows,
) -> Result<EntryUpdate, ValueError> {
	rows.encoded(host, store)?;
	Ok(EntryUpdate {
		group: store.group_of(key_hash),
	})
}

pub(crate) fn update_row_in_entry(
	host: &mut dyn HostContext,
	store: &Store,
	prepared: &EntryUpdate,
	pre_row_number: RowNumber,
	rows: &mut JoinRows,
	row_idx: usize,
) -> Result<bool, ValueError> {
	let encoded = rows.encoded(host, store)?;
	let row = encoded.row(row_idx).clone();
	let post_row_number = encoded.number(row_idx);
	let held = match rows.held.remove(&pre_row_number) {
		Some(held) => held,
		None => store.get_row_in(host, prepared.group, pre_row_number)?.is_some(),
	};
	if !held {
		return Ok(false);
	}
	if pre_row_number != post_row_number {
		store.remove_row_in(host, prepared.group, from_ref(&pre_row_number))?;
	}
	store.write_rows(host, vec![(prepared.group, post_row_number, row)])?;
	Ok(true)
}

pub(crate) fn update_single_row_in_entry(
	host: &mut dyn HostContext,
	store: &Store,
	key_hash: &Hash128,
	pre_row_number: RowNumber,
	rows: &mut JoinRows,
	row_idx: usize,
) -> Result<bool, ValueError> {
	let prepared = EntryUpdate {
		group: store.group_of(key_hash),
	};
	update_row_in_entry(host, store, &prepared, pre_row_number, rows, row_idx)
}

pub(crate) fn is_first_right_row(
	host: &mut dyn HostContext,
	right_store: &Store,
	key_hash: &Hash128,
) -> Result<bool, ValueError> {
	Ok(!right_store.contains_key(host, key_hash)?)
}

#[instrument(name = "flow::operator::join::decode_run", level = "trace", skip_all, fields(rows = bytes_slice.len()))]
fn decode_run(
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

fn refuse_partial_stamps(columns: &RecordBatch, column: SystemColumn) -> Result<(), ValueError> {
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

fn stream_join_blocks<F>(
	host: &mut dyn HostContext,
	store: &Store,
	key_hash: &Hash128,
	join_block: F,
) -> Result<Vec<Diff>, ValueError>
where
	F: FnMut(&mut dyn HostContext, &RecordBatch) -> Result<Vec<Diff>, ValueError>,
{
	let mut join_block = join_block;
	stream_join_blocks_encoded(host, store, key_hash, false, |host, opposite, _| join_block(host, opposite))
}

#[instrument(name = "flow::operator::join::probe", level = "trace", skip_all, fields(blocks = tracing::field::Empty, rows = tracing::field::Empty))]
pub(crate) fn stream_join_blocks_encoded<F>(
	host: &mut dyn HostContext,
	store: &Store,
	key_hash: &Hash128,
	want_encoded: bool,
	mut join_block: F,
) -> Result<Vec<Diff>, ValueError>
where
	F: FnMut(&mut dyn HostContext, &RecordBatch, &[(RowNumber, EncodedBytes)]) -> Result<Vec<Diff>, ValueError>,
{
	let limit = host.config_uint8(ConfigKey::FlowJoinProbeBlockSize) as usize;
	let mut out = Vec::new();
	let mut after: Option<RowNumber> = None;
	let mut blocks = 0u64;
	let mut rows = 0u64;
	loop {
		let block = store.rows_for_key(host, key_hash, after.as_ref(), limit)?;
		if block.is_empty() {
			break;
		}
		blocks += 1;
		rows += block.len() as u64;
		let last = block.last().unwrap().0;
		let exhausted = block.len() < limit;
		let encoded = match want_encoded {
			true => block.clone(),
			false => Vec::new(),
		};
		let opposite = columns_from_block(host, store, block)?;
		out.extend(join_block(host, &opposite, &encoded)?);
		if exhausted {
			break;
		}
		after = Some(last);
	}
	let span = Span::current();
	span.record("blocks", blocks);
	span.record("rows", rows);
	Ok(out)
}

pub(crate) struct JoinEmitContext<'a> {
	pub opposite_store: &'a Store,
	pub key_hash: &'a Hash128,
	pub operator: &'a JoinOperator,
}

#[instrument(name = "flow::operator::join::emit_update_joined", level = "trace", skip_all)]
pub(crate) fn emit_update_joined_columns(
	host: &mut dyn HostContext,
	pre: &RecordBatch,
	post: &RecordBatch,
	row_idx: usize,
	primary_side: JoinSide,
	ctx: &JoinEmitContext<'_>,
) -> Result<Vec<Diff>, ValueError> {
	stream_join_blocks(host, ctx.opposite_store, ctx.key_hash, |host, opposite| {
		let (pre_joined, post_joined) = match primary_side {
			JoinSide::Left => (
				ctx.operator.join_columns_one_to_many(
					host,
					pre,
					row_idx,
					opposite,
					Identity::Existing,
				)?,
				ctx.operator.join_columns_one_to_many(
					host,
					post,
					row_idx,
					opposite,
					Identity::Existing,
				)?,
			),
			JoinSide::Right => (
				ctx.operator.join_columns_many_to_one(
					host,
					opposite,
					pre,
					row_idx,
					Identity::Existing,
				)?,
				ctx.operator.join_columns_many_to_one(
					host,
					opposite,
					post,
					row_idx,
					Identity::Existing,
				)?,
			),
		};

		if pre_joined.is_empty() || post_joined.is_empty() {
			Ok(Vec::new())
		} else {
			Ok(vec![Diff::update(pre_joined.existing, post_joined.existing)])
		}
	})
}

#[instrument(name = "flow::operator::join::emit_joined", level = "trace", skip_all)]
pub(crate) fn emit_joined_columns_batch(
	host: &mut dyn HostContext,
	primary: &RecordBatch,
	primary_indices: &[usize],
	primary_side: JoinSide,
	ctx: &JoinEmitContext<'_>,
) -> Result<Vec<Diff>, ValueError> {
	if primary_indices.is_empty() {
		return Ok(Vec::new());
	}

	stream_join_blocks(host, ctx.opposite_store, ctx.key_hash, |host, opposite| {
		let opposite_indices: Vec<usize> = (0..opposite.num_rows()).collect();
		let joined = match primary_side {
			JoinSide::Left => ctx.operator.join_columns_cartesian(
				host,
				primary,
				primary_indices,
				opposite,
				&opposite_indices,
				Identity::Mint,
			)?,
			JoinSide::Right => ctx.operator.join_columns_cartesian(
				host,
				opposite,
				&opposite_indices,
				primary,
				primary_indices,
				Identity::Mint,
			)?,
		};

		Ok(joined.published())
	})
}

#[instrument(name = "flow::operator::join::emit_remove_joined", level = "trace", skip_all)]
pub(crate) fn emit_remove_joined_columns_batch(
	host: &mut dyn HostContext,
	primary: &RecordBatch,
	primary_indices: &[usize],
	primary_side: JoinSide,
	ctx: &JoinEmitContext<'_>,
) -> Result<Vec<Diff>, ValueError> {
	if primary_indices.is_empty() {
		return Ok(Vec::new());
	}

	stream_join_blocks(host, ctx.opposite_store, ctx.key_hash, |host, opposite| {
		let opposite_indices: Vec<usize> = (0..opposite.num_rows()).collect();
		let joined = match primary_side {
			JoinSide::Left => ctx.operator.join_columns_cartesian(
				host,
				primary,
				primary_indices,
				opposite,
				&opposite_indices,
				Identity::Consume,
			)?,
			JoinSide::Right => ctx.operator.join_columns_cartesian(
				host,
				opposite,
				&opposite_indices,
				primary,
				primary_indices,
				Identity::Consume,
			)?,
		};

		Ok(joined.withdrawn().into_iter().collect())
	})
}

#[instrument(name = "flow::operator::join::for_each_left_block", level = "trace", skip_all)]
pub(crate) fn for_each_left_block<F>(
	host: &mut dyn HostContext,
	left_store: &Store,
	key_hash: &Hash128,
	mut on_block: F,
) -> Result<(), ValueError>
where
	F: FnMut(&mut dyn HostContext, &RecordBatch) -> Result<(), ValueError>,
{
	let limit = host.config_uint8(ConfigKey::FlowJoinProbeBlockSize) as usize;
	let mut after: Option<RowNumber> = None;
	loop {
		let block = left_store.rows_for_key(host, key_hash, after.as_ref(), limit)?;
		if block.is_empty() {
			break;
		}
		let last = block.last().unwrap().0;
		let exhausted = block.len() < limit;
		let left_columns = columns_from_block(host, left_store, block)?;
		on_block(host, &left_columns)?;
		if exhausted {
			break;
		}
		after = Some(last);
	}
	Ok(())
}

#[cfg(test)]
mod tests;
