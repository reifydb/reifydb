// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	bytes::EncodedBytes,
	envelope::Envelope,
	layout::RowLayout,
	pod::EncodedPodRow,
	shape::{RowShapeField, fingerprint::RowShapeFingerprint},
	view::Row,
};
use reifydb_core::internal;
use reifydb_value::{
	error::ValueError,
	value::{
		Value, blob::Blob, constraint::Constraint, row_number::RowNumber, system_columns::SystemColumn,
		value_type::field::FieldType,
	},
};
use smallvec::SmallVec;
use tracing::instrument;

use crate::operator::{
	host::HostContext,
	join::{rows::SideRows, state::JoinSide, store::Store},
	take::{enum_value, none_of, system_slot},
};

fn shape_field_type(store: &Store, field: &RowShapeField) -> FieldType {
	FieldType {
		value_type: store.enum_type(&field.name).cloned().unwrap_or_else(|| field.constraint.get_type()),
		optional: field.constraint.is_optional(),
		bytes_max: None,
		dictionary_id: match field.constraint.constraint() {
			Some(Constraint::Dictionary(id, _)) => Some(*id),
			_ => None,
		},
		sumtype: None,
	}
}

fn system_field(column: SystemColumn) -> (String, FieldType) {
	(column.name().to_string(), FieldType::from(column.ty()))
}

fn stamp_value(column: SystemColumn, envelope: &Envelope) -> Value {
	let value = match column {
		SystemColumn::Partitions => {
			envelope.partition().map(|partition| Value::Blob(Blob::from(partition.as_bytes().to_vec())))
		}
		SystemColumn::CreatedAt => envelope.created_at().map(Value::DateTime),
		SystemColumn::UpdatedAt => envelope.updated_at().map(Value::DateTime),
		SystemColumn::Time => envelope.time().map(Value::DateTime),
		SystemColumn::CommitVersion => envelope.commit_version().map(Value::Uint64),
		SystemColumn::RowNumbers | SystemColumn::Sequence => None,
	};
	value.unwrap_or_else(|| Value::none_of(column.ty()))
}

#[instrument(name = "flow::operator::join::decode_run", level = "trace", skip_all, fields(rows = bytes_slice.len()))]
pub(crate) fn decode_run(
	host: &mut dyn HostContext,
	store: &Store,
	fingerprint: RowShapeFingerprint,
	ids: &[RowNumber],
	bytes_slice: &[EncodedBytes],
) -> Result<SideRows, ValueError> {
	let shape = store
		.get_row_shape(host, fingerprint)?
		.ok_or_else(|| ValueError(Box::new(internal!("Row shape not found in store"))))?;
	let mut envelopes: Vec<&Envelope> = Vec::with_capacity(bytes_slice.len());
	for bytes in bytes_slice {
		envelopes.push(Envelope::try_view(EncodedPodRow::view(bytes))?);
	}
	let stamps: Vec<SystemColumn> = match store.side() {
		JoinSide::Left => [
			SystemColumn::Partitions,
			SystemColumn::CreatedAt,
			SystemColumn::UpdatedAt,
			SystemColumn::Time,
			SystemColumn::CommitVersion,
		]
		.into_iter()
		.filter(|column| {
			let stamped = envelopes
				.iter()
				.filter(|envelope| !matches!(stamp_value(*column, envelope), Value::None { .. }))
				.count();
			assert_all_or_none(*column, stamped, envelopes.len());
			stamped > 0
		})
		.collect(),
		JoinSide::Right => {
			let mut stamps = vec![SystemColumn::CreatedAt, SystemColumn::UpdatedAt];
			if envelopes.iter().any(|envelope| envelope.time().is_some()) {
				stamps.push(SystemColumn::Time);
			}
			stamps
		}
	};
	let layout = RowLayout::overlay(
		shape.fields()
			.iter()
			.map(|field| (field.name.clone(), shape_field_type(store, field)))
			.chain([system_field(SystemColumn::RowNumbers)])
			.chain(stamps.iter().map(|column| system_field(*column))),
	)?;
	let side = store.side();
	let rows: Arc<[Row]> = envelopes
		.iter()
		.zip(ids)
		.map(|(envelope, id)| {
			let body = envelope.body();
			let values: SmallVec<_> = shape
				.fields()
				.iter()
				.enumerate()
				.map(|(index, field)| {
					enum_value(
						match shape.get_value(body, index) {
							Value::None {
								..
							} => Value::none_of(field.constraint.get_type()),
							value => value,
						},
						store.enum_type(&field.name),
					)
				})
				.chain([Value::Uint64(id.value())])
				.chain(stamps.iter().map(|column| match (side, column) {
					(JoinSide::Right, SystemColumn::CreatedAt | SystemColumn::UpdatedAt) => {
						Value::DateTime(
							envelope.time()
								.or_else(|| envelope.created_at())
								.unwrap_or_else(|| {
									panic!(
										"a right join row has neither #time nor #created_at"
									)
								}),
						)
					}
					_ => stamp_value(*column, envelope),
				}))
				.collect();
			Row::new(SmallVec::new(), values)
		})
		.collect();
	SideRows::new(&layout, rows)
}

pub(crate) fn refuse_partial_stamps(rows: &SideRows, column: SystemColumn) -> Result<(), ValueError> {
	let Some(slot) = system_slot(rows.layout(), column) else {
		return Ok(());
	};
	let nones = rows.rows().iter().filter(|row| matches!(row.value(slot), Value::None { .. })).count();
	if nones == 0 || nones == rows.num_rows() {
		return Ok(());
	}
	Err(ValueError(Box::new(internal!(
		"{} of {} left rows have no {} stamp; a join side must stamp all of its rows or none",
		nones,
		rows.num_rows(),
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

#[instrument(name = "flow::operator::join::merge_runs", level = "trace", skip_all, fields(runs = runs.len()))]
pub(crate) fn merge_runs(runs: Vec<SideRows>, side: JoinSide) -> Result<SideRows, ValueError> {
	let mut columns: Vec<(String, FieldType)> = Vec::new();
	for run in &runs {
		for column in run.layout().user_columns() {
			if !columns.iter().any(|(name, _)| *name == column.name) {
				columns.push((column.name.clone(), column.field_type.clone()));
			}
		}
	}
	let total: usize = runs.iter().map(|run| run.num_rows()).sum();
	let mut stamps: Vec<SystemColumn> = Vec::new();
	for column in SystemColumn::ALL {
		let stamped: usize = runs
			.iter()
			.filter(|run| system_slot(run.layout(), column).is_some())
			.map(|run| match column {
				SystemColumn::Time => run.times().iter().filter(|time| time.is_some()).count(),
				_ => run.num_rows(),
			})
			.sum();
		if side == JoinSide::Left && column != SystemColumn::RowNumbers {
			assert_all_or_none(column, stamped, total);
		}
		if stamped > 0 {
			stamps.push(column);
		}
	}
	let layout = RowLayout::overlay(columns.into_iter().chain(stamps.iter().map(|column| system_field(*column))))?;
	let mut rows: Vec<Row> = Vec::with_capacity(total);
	for run in &runs {
		let slots: Vec<_> = layout
			.columns()
			.iter()
			.map(|column| {
				run.layout()
					.columns()
					.iter()
					.find(|found| found.name == column.name)
					.map(|found| found.slot)
			})
			.collect();
		for row in run.rows() {
			let values: SmallVec<_> = layout
				.columns()
				.iter()
				.zip(&slots)
				.map(|(column, slot)| match slot {
					Some(slot) => row.value(*slot),
					None => none_of(column),
				})
				.collect();
			rows.push(Row::new(SmallVec::new(), values));
		}
	}
	SideRows::new(&layout, rows.into())
}

#[instrument(name = "flow::operator::join::columns_from_block", level = "trace", skip_all, fields(rows = block.len()))]
pub(crate) fn columns_from_block(
	host: &mut dyn HostContext,
	store: &Store,
	block: Vec<(RowNumber, EncodedBytes)>,
) -> Result<SideRows, ValueError> {
	let runs = decode_runs(host, store, block)?;
	if runs.len() == 1 {
		return Ok(runs.into_iter().next().unwrap());
	}
	if runs.is_empty() {
		return Ok(SideRows::empty());
	}
	merge_runs(runs, store.side())
}

pub(crate) fn decode_runs(
	host: &mut dyn HostContext,
	store: &Store,
	block: Vec<(RowNumber, EncodedBytes)>,
) -> Result<Vec<SideRows>, ValueError> {
	let mut runs: Vec<SideRows> = Vec::new();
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
