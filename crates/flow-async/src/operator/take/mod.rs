// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap, HashSet},
	sync::Arc,
};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	envelope::{Envelope, EnvelopeBuilder},
	layout::RowLayout,
	pod::{EncodedPodRow, EncodedPodRowBuilder},
	shape::{RowFamily, RowShape, RowShapeField},
};
use reifydb_core::{
	interface::{catalog::flow::OperatorId, change::Diff},
	internal_err,
	metrics::heap::HeapSize,
	value::batch::{encoded::from_encoded_bytes, select::take_rows},
};
use reifydb_macro::operator_state;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	util::cowvec::CowVec,
	value::{
		column_view::ColumnView,
		container::temporal_array::datetime_array,
		datetime::DateTime,
		row_number::RowNumber,
		system_columns::{SystemColumn, created_at, stamp_system_columns, updated_at, user_columns},
	},
};

use crate::operator::row_times;

mod apply;
mod host;
mod state;

#[operator_state]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, HeapSize)]
struct RowAge {
	created_at: DateTime,
	row: RowNumber,
}

impl RowAge {
	fn of(created_at: Option<DateTime>, row: RowNumber) -> Self {
		reifydb_assertions! {
			assert!(
				created_at.is_some(),
				"row {:?} reached take without a created_at, so it ties with every other stampless row at \
				 the epoch and the window silently orders by row number alone",
				row
			);
		}
		Self {
			created_at: created_at.unwrap_or_default(),
			row,
		}
	}
}

#[operator_state]
#[derive(Debug, Clone, Default, HeapSize)]
pub(crate) struct TakeState {
	by_age: BTreeMap<RowAge, RowNumber>,
	by_row: HashMap<RowNumber, (RowAge, usize, bool)>,
	candidates_by_age: BTreeMap<RowAge, RowNumber>,
	candidates_by_row: HashMap<RowNumber, (RowAge, usize, bool)>,
}

impl TakeState {
	fn holds(&self, row: &RowNumber) -> bool {
		self.by_row.contains_key(row) || self.candidates_by_row.contains_key(row)
	}
}

pub(crate) struct TakeRows {
	stored: HashSet<RowNumber>,
	fresh: HashMap<RowNumber, EncodedBytes>,
}

impl TakeRows {
	fn of(state: &TakeState) -> Self {
		Self {
			stored: state.by_row.keys().chain(state.candidates_by_row.keys()).copied().collect(),
			fresh: HashMap::new(),
		}
	}
}

pub struct TakePlan {
	parent_layout: Option<RowLayout>,
	operator: OperatorId,
	limit: usize,
}

pub struct TakeOperator {
	plan: TakePlan,
	shape: Option<(SchemaRef, RowShape)>,
}

fn user_views(columns: &RecordBatch) -> Result<Vec<ColumnView<'_>>, ValueError> {
	user_columns(columns).map(|(field, array)| ColumnView::try_from((array, field.as_ref()))).collect()
}

fn row_shape_from_columns(cols: &RecordBatch) -> Result<RowShape, ValueError> {
	let fields: Vec<RowShapeField> = user_views(cols)?
		.iter()
		.map(|view| RowShapeField::unconstrained(view.field.name().clone(), view.get_type()))
		.collect();
	Ok(RowShape::new(RowFamily::Pod, fields))
}

fn row_shape_for(cache: &mut Option<(SchemaRef, RowShape)>, cols: &RecordBatch) -> Result<RowShape, ValueError> {
	if let Some((schema, shape)) = cache.as_ref()
		&& schema == cols.schema_ref()
	{
		return Ok(shape.clone());
	}
	let shape = row_shape_from_columns(cols)?;
	*cache = Some((cols.schema(), shape.clone()));
	Ok(shape)
}

fn encode_take_rows(shape: &RowShape, columns: &RecordBatch) -> Result<Vec<EncodedBytes>, ValueError> {
	let views = user_views(columns)?;
	let mut bodies: Vec<EncodedPodRowBuilder> = (0..columns.num_rows()).map(|_| shape.allocate_pod()).collect();
	shape.write_columns(&mut bodies, &views)?;
	let created = created_at(columns)?;
	let updated = updated_at(columns)?;
	let times = row_times(columns)?;
	Ok(bodies
		.into_iter()
		.enumerate()
		.map(|(row, body)| {
			let mut envelope = EnvelopeBuilder::new()
				.created_at(created.get(row).copied().unwrap_or_default())
				.updated_at(updated.get(row).copied().unwrap_or_default());
			if let Some(time) = times.get(row).copied().flatten() {
				envelope = envelope.time(time);
			}
			envelope.build(body.freeze().as_slice()).into_bytes()
		})
		.collect())
}

fn decode_take_rows(shape: &RowShape, rows: &[(RowNumber, EncodedBytes)]) -> Result<RecordBatch, ValueError> {
	let mut envelopes: Vec<&Envelope> = Vec::with_capacity(rows.len());
	for (_, encoded) in rows {
		envelopes.push(Envelope::try_view(EncodedPodRow::view(encoded))?);
	}
	let bodies: Vec<EncodedBytes> =
		envelopes.iter().map(|envelope| EncodedBytes(CowVec::new(envelope.body().to_vec()))).collect();
	let numbers: Vec<RowNumber> = rows.iter().map(|&(row_number, _)| row_number).collect();

	let decoded = from_encoded_bytes(shape, &numbers, &bodies)?;
	let mut stamps: Vec<(SystemColumn, ArrayRef)> = vec![
		(
			SystemColumn::CreatedAt,
			Arc::new(datetime_array(
				envelopes.iter().map(|envelope| envelope.created_at().unwrap_or_default()),
			)),
		),
		(
			SystemColumn::UpdatedAt,
			Arc::new(datetime_array(
				envelopes.iter().map(|envelope| envelope.updated_at().unwrap_or_default()),
			)),
		),
	];
	if let Some(times) = envelopes.iter().map(|envelope| envelope.time()).collect::<Option<Vec<DateTime>>>() {
		stamps.push((SystemColumn::Time, Arc::new(datetime_array(times))));
	}
	stamp_system_columns(decoded, stamps)
}

fn is_timed(encoded: &EncodedBytes) -> Result<bool, ValueError> {
	Ok(Envelope::try_view(EncodedPodRow::view(encoded))?.time().is_some())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
	Insert,
	Update,
	Remove,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
	Input,
	Stored {
		timed: bool,
	},
}

struct Group {
	kind: Kind,
	source: Source,
	indices: Vec<usize>,
	stored: Vec<(RowNumber, Option<EncodedBytes>)>,
}

pub(crate) struct Output {
	shape: RowShape,
	pre: RecordBatch,
	post: RecordBatch,
	epochs: Vec<Vec<Group>>,
	seen: HashSet<RowNumber>,
}

impl Output {
	fn new(shape: RowShape, pre: RecordBatch, post: RecordBatch) -> Self {
		Self {
			shape,
			pre,
			post,
			epochs: vec![Vec::new()],
			seen: HashSet::new(),
		}
	}

	fn unread(&self) -> impl Iterator<Item = RowNumber> + '_ {
		self.epochs
			.iter()
			.flatten()
			.flat_map(|group| group.stored.iter())
			.filter(|(_, encoded)| encoded.is_none())
			.map(|(row, _)| *row)
	}

	fn input(&mut self, kind: Kind, row_number: RowNumber, row_idx: usize) {
		self.group(kind, Source::Input, row_number).indices.push(row_idx);
	}

	fn stored(&mut self, kind: Kind, row_number: RowNumber, timed: bool, encoded: Option<EncodedBytes>) {
		let source = Source::Stored {
			timed,
		};
		self.group(kind, source, row_number).stored.push((row_number, encoded));
	}

	fn group(&mut self, kind: Kind, source: Source, row_number: RowNumber) -> &mut Group {
		if !self.seen.insert(row_number) {
			self.seen.clear();
			self.seen.insert(row_number);
			self.epochs.push(Vec::new());
		}
		let epoch = self.epochs.last_mut().unwrap();
		match epoch.iter().position(|group| group.kind == kind && group.source == source) {
			Some(index) => &mut epoch[index],
			None => {
				epoch.push(Group {
					kind,
					source,
					indices: Vec::new(),
					stored: Vec::new(),
				});
				epoch.last_mut().unwrap()
			}
		}
	}

	fn finish(
		self,
		loaded: &HashMap<RowNumber, EncodedBytes>,
		output_diffs: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		for group in self.epochs.into_iter().flatten() {
			match (group.kind, group.source) {
				(Kind::Insert, Source::Input) => {
					let mut indices = group.indices;
					indices.sort_unstable();
					output_diffs.push(Diff::insert(take_rows(&self.post, &indices)?))
				}
				(Kind::Remove, Source::Input) => {
					output_diffs.push(Diff::remove(take_rows(&self.pre, &group.indices)?))
				}
				(Kind::Update, _) => output_diffs.push(Diff::update(
					take_rows(&self.pre, &group.indices)?,
					take_rows(&self.post, &group.indices)?,
				)),
				(
					kind,
					Source::Stored {
						..
					},
				) => {
					let mut stored = Vec::with_capacity(group.stored.len());
					for (row, encoded) in group.stored {
						let encoded = match encoded {
							Some(encoded) => encoded,
							None => match loaded.get(&row) {
								Some(encoded) => encoded.clone(),
								None => {
									return internal_err!(
										"a stored take row was emitted without its bytes"
									);
								}
							},
						};
						stored.push((row, encoded));
					}
					let cols = decode_take_rows(&self.shape, &stored)?;
					if user_columns(&cols).next().is_some() {
						output_diffs.push(match kind {
							Kind::Insert => Diff::insert(cols),
							_ => Diff::remove(cols),
						});
					}
				}
			}
		}
		Ok(())
	}
}

impl TakeOperator {
	pub fn new(parent_layout: Option<RowLayout>, operator: OperatorId, limit: usize) -> Self {
		Self {
			plan: TakePlan {
				parent_layout,
				operator,
				limit,
			},
			shape: None,
		}
	}

	pub(crate) fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(self.plan.parent_layout.clone())
	}
}

#[cfg(test)]
mod tests;
