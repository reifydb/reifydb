// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, VecDeque};

use reifydb_codec::row::{
	bytes::{EncodedBytes, read_fingerprint},
	layout::{LayoutColumn, RowLayout},
	shape::{RowShape, fingerprint::RowShapeFingerprint},
	view::{OVERLAY_INLINE_CAP, Row, RowBase, RowHeader, RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	error::CoreError,
	interface::catalog::{column::Column, dictionary::Dictionary},
	internal_error,
};
use reifydb_evaluate::tree::row::overlay_row;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		constraint::Constraint,
		dictionary::{DictionaryEntryId, DictionaryId},
		partition::Partition,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use smallvec::SmallVec;

use crate::vm::volcano::query::QueryContext;

pub(crate) type Stamps = SmallVec<[Value; OVERLAY_INLINE_CAP]>;

pub(crate) enum StoredRead {
	Plain,
	Decode(DictionaryId, Option<Dictionary>),
}

pub(crate) enum ScanEntry {
	Stamp(String, FieldType),
	Stored {
		column: Column,
		index: u16,
		read: StoredRead,
	},
	Header(SystemColumn, RowHeader),
}

struct StoredCheck {
	name: String,
	index: u16,
	storage: ValueType,
}

struct DictionaryRead {
	position: usize,
	index: u16,
	id: DictionaryId,
	dictionary: Option<Dictionary>,
	target: ValueType,
	optional: bool,
}

pub(crate) struct StoredRows {
	source: String,
	layout: RowLayout,
	checks: Vec<StoredCheck>,
	dictionaries: Vec<DictionaryRead>,
	shapes: HashMap<RowShapeFingerprint, RowShape>,
}

pub(crate) struct Fetched {
	pub bytes: EncodedBytes,
	pub row_number: RowNumber,
	pub stamps: Stamps,
}

impl StoredRows {
	pub(crate) fn new(source: String, entries: Vec<ScanEntry>) -> Result<Self, ValueError> {
		let stamp_count = entries.iter().filter(|entry| matches!(entry, ScanEntry::Stamp(..))).count();
		let mut columns = Vec::with_capacity(entries.len());
		let mut checks = Vec::new();
		let mut dictionaries = Vec::new();
		let mut stamp = 0usize;
		for entry in entries {
			match entry {
				ScanEntry::Stamp(name, field_type) => {
					columns.push(LayoutColumn {
						name,
						field_type,
						slot: RowSlot::Overlay(RowOverlayIndex::try_from(stamp)?),
					});
					stamp += 1;
				}
				ScanEntry::Header(system, value) => columns.push(LayoutColumn {
					name: system.name().to_string(),
					field_type: system_field_type(system),
					slot: RowSlot::Header {
						base: 0,
						value,
					},
				}),
				ScanEntry::Stored {
					column,
					index,
					read,
				} => {
					let declared = column.constraint.get_type();
					let optional = column.constraint.is_optional();
					let sumtype = match column.constraint.constraint() {
						Some(Constraint::SumType(id)) => Some(*id),
						_ => None,
					};
					let (storage, field_type, slot) = match read {
						StoredRead::Plain => (
							declared.clone(),
							FieldType {
								value_type: declared,
								optional,
								bytes_max: None,
								dictionary_id: None,
								sumtype,
							},
							RowSlot::Base {
								base: 0,
								index,
							},
						),
						StoredRead::Decode(id, dictionary) => {
							let slot = RowSlot::Overlay(RowOverlayIndex::try_from(
								stamp_count + dictionaries.len(),
							)?);
							dictionaries.push(DictionaryRead {
								position: columns.len(),
								index,
								id,
								dictionary,
								target: declared.clone(),
								optional,
							});
							(
								ValueType::DictionaryId,
								FieldType {
									value_type: declared,
									optional,
									bytes_max: None,
									dictionary_id: None,
									sumtype,
								},
								slot,
							)
						}
					};
					checks.push(StoredCheck {
						name: column.name.clone(),
						index,
						storage,
					});
					columns.push(LayoutColumn {
						name: column.name,
						field_type,
						slot,
					});
				}
			}
		}
		Ok(Self {
			source,
			layout: RowLayout::new(columns),
			checks,
			dictionaries,
			shapes: HashMap::new(),
		})
	}

	pub(crate) fn layout(&self) -> &RowLayout {
		&self.layout
	}

	pub(crate) fn keep_dictionary_ids(&mut self) {
		let mut columns = self.layout.columns().to_vec();
		for read in self.dictionaries.drain(..) {
			columns[read.position].field_type = FieldType {
				value_type: ValueType::DictionaryId,
				optional: read.optional,
				bytes_max: None,
				dictionary_id: Some(read.id),
				sumtype: None,
			};
			columns[read.position].slot = RowSlot::Base {
				base: 0,
				index: read.index,
			};
		}
		self.layout = RowLayout::new(columns);
	}

	pub(crate) fn rows(
		&mut self,
		rx: &mut Transaction<'_>,
		ctx: &QueryContext,
		fetched: Vec<Fetched>,
	) -> Result<VecDeque<Row>, ValueError> {
		let mut rows = Vec::with_capacity(fetched.len());
		for Fetched {
			bytes,
			row_number,
			stamps,
		} in fetched
		{
			let shape = self.shape(rx, ctx, read_fingerprint(&bytes))?;
			let mut bases = SmallVec::new();
			bases.push(RowBase::new(bytes, shape, row_number));
			rows.push(Row::new(bases, stamps));
		}
		let decoded = self.decode_dictionaries(rx, ctx, &rows)?;
		Ok(rows.into_iter()
			.enumerate()
			.map(|(position, row)| match decoded.is_empty() {
				true => row,
				false => {
					let (bases, mut overlay) = row.into_parts();
					overlay.extend(decoded.iter().map(|values| values[position].clone()));
					Row::new(bases, overlay)
				}
			})
			.collect())
	}

	fn decode_dictionaries(
		&mut self,
		rx: &mut Transaction<'_>,
		ctx: &QueryContext,
		rows: &[Row],
	) -> Result<Vec<Vec<Value>>, ValueError> {
		let mut decoded = Vec::with_capacity(self.dictionaries.len());
		for read in &mut self.dictionaries {
			let dictionary = match &read.dictionary {
				Some(dictionary) => dictionary.clone(),
				None => {
					let found = ctx.services.catalog.find_dictionary(rx, read.id)?.ok_or_else(
						|| {
							internal_error!(
								"dictionary {:?} of {} is not in the catalog",
								read.id,
								self.source
							)
						},
					)?;
					read.dictionary = Some(found.clone());
					found
				}
			};
			let slot = RowSlot::Base {
				base: 0,
				index: read.index,
			};
			let mut distinct: Vec<DictionaryEntryId> = Vec::new();
			let mut positions: HashMap<u128, usize> = HashMap::new();
			let picks: Vec<Option<usize>> = rows
				.iter()
				.map(|row| {
					row.dictionary_id(slot).map(|id| {
						*positions.entry(id.to_u128()).or_insert_with(|| {
							distinct.push(id);
							distinct.len() - 1
						})
					})
				})
				.collect();
			let found = match distinct.is_empty() {
				true => Vec::new(),
				false => rx.get_from_dictionary(&dictionary, &distinct)?,
			};
			if found.len() != distinct.len() {
				return Err(internal_error!(
					"a dictionary get answered {} values for {} ids",
					found.len(),
					distinct.len()
				));
			}
			let none = Value::none_of(read.target.clone());
			decoded.push(picks
				.into_iter()
				.map(|pick| match pick.and_then(|position| found[position].clone()) {
					Some(value) => value,
					None => none.clone(),
				})
				.collect());
		}
		Ok(decoded)
	}

	fn shape(
		&mut self,
		rx: &mut Transaction<'_>,
		ctx: &QueryContext,
		fingerprint: RowShapeFingerprint,
	) -> Result<RowShape, ValueError> {
		if let Some(shape) = self.shapes.get(&fingerprint) {
			return Ok(shape.clone());
		}
		let shape = ctx.services.catalog.get_or_load_row_shape(fingerprint, rx)?.ok_or_else(|| {
			internal_error!("RowShape with fingerprint {:?} not found for {}", fingerprint, self.source)
		})?;
		for check in &self.checks {
			check_stored(&shape, check)?;
		}
		self.shapes.insert(fingerprint, shape.clone());
		Ok(shape)
	}
}

fn check_stored(shape: &RowShape, check: &StoredCheck) -> Result<(), ValueError> {
	let index = usize::from(check.index);
	let Some(field) = shape.get_field(index) else {
		return Ok(());
	};
	let stored = field.constraint.get_type();
	let fits = match is_value_read(&check.storage) {
		true => is_value_read(&stored),
		false => shape.check_field(index, &check.storage).is_ok(),
	};
	match fits {
		true => Ok(()),
		false => Err(CoreError::FrameError {
			message: format!(
				"type mismatch for column '{}'({}): incompatible with value {}",
				check.name,
				check.storage,
				stored
			),
		}
		.into()),
	}
}

fn is_value_read(value_type: &ValueType) -> bool {
	matches!(value_type, ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_))
}

fn system_field_type(system: SystemColumn) -> FieldType {
	FieldType::from(system.ty())
}

pub(crate) fn stored_entries(
	columns: &[Column],
	first_index: u16,
	reads: impl IntoIterator<Item = StoredRead>,
) -> Result<Vec<ScanEntry>, ValueError> {
	columns.iter()
		.zip(reads)
		.enumerate()
		.map(|(position, (column, read))| {
			let index = u16::try_from(position)
				.ok()
				.and_then(|position| position.checked_add(first_index))
				.ok_or_else(|| {
					internal_error!("column {} is past what a row slot can name", position)
				})?;
			Ok(ScanEntry::Stored {
				column: column.clone(),
				index,
				read,
			})
		})
		.collect()
}

pub(crate) fn stored_reads(columns: &[Column], dictionaries: Vec<Option<Dictionary>>) -> Vec<StoredRead> {
	columns.iter()
		.zip(dictionaries)
		.map(|(column, dictionary)| match (column.dictionary_id, dictionary) {
			(Some(id), Some(dictionary)) => StoredRead::Decode(id, Some(dictionary)),
			_ => StoredRead::Plain,
		})
		.collect()
}

pub(crate) fn find_dictionaries(
	columns: &[Column],
	ctx: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<Vec<Option<Dictionary>>, ValueError> {
	let mut found = Vec::with_capacity(columns.len());
	for column in columns {
		found.push(match column.dictionary_id {
			Some(id) => ctx.services.catalog.find_dictionary(rx, id)?,
			None => None,
		});
	}
	Ok(found)
}

pub(crate) fn system_entries(system: &[SystemColumn]) -> Vec<ScanEntry> {
	system.iter()
		.map(|column| match column {
			SystemColumn::CreatedAt => ScanEntry::Header(*column, RowHeader::CreatedAt),
			SystemColumn::UpdatedAt => ScanEntry::Header(*column, RowHeader::UpdatedAt),
			SystemColumn::Time => ScanEntry::Header(*column, RowHeader::Time),
			SystemColumn::Sequence => ScanEntry::Header(*column, RowHeader::Sequence),
			SystemColumn::RowNumbers | SystemColumn::Partitions | SystemColumn::CommitVersion => {
				ScanEntry::Stamp(column.name().to_string(), system_field_type(*column))
			}
		})
		.collect()
}

pub(crate) fn system_stamps(
	system: &[SystemColumn],
	row_number: RowNumber,
	partition: Option<Partition>,
	commit_version: Option<u64>,
) -> Result<Stamps, ValueError> {
	let mut stamps = Stamps::new();
	for column in system {
		match column {
			SystemColumn::RowNumbers => stamps.push(Value::Uint64(row_number.0)),
			SystemColumn::Partitions => stamps.push(Value::Uint128(partition.unwrap_or_default().0)),
			SystemColumn::CommitVersion => match commit_version {
				Some(version) => stamps.push(Value::Uint64(version)),
				None => return Err(internal_error!("a scan listed #commit_version without one")),
			},
			SystemColumn::CreatedAt
			| SystemColumn::UpdatedAt
			| SystemColumn::Time
			| SystemColumn::Sequence => {}
		}
	}
	Ok(stamps)
}

pub(crate) fn overlay_layout(entries: Vec<ScanEntry>, source: String) -> Result<RowLayout, ValueError> {
	let stored = StoredRows::new(source, entries)?;
	RowLayout::overlay(
		stored.layout().columns().iter().map(|column| (column.name.clone(), column.field_type.clone())),
	)
}

pub(crate) fn split_against(
	layout: &RowLayout,
	found: &RowLayout,
	rows: Vec<Row>,
	source: &str,
) -> Result<VecDeque<Row>, ValueError> {
	let mut picks = Vec::with_capacity(layout.columns().len());
	let mut adopted = Vec::new();
	for (index, column) in layout.columns().iter().enumerate() {
		let Some(position) = found.position(&column.name) else {
			return Err(internal_error!("{} gave no column {}", source, column.name));
		};
		let expected = &column.field_type.value_type;
		let given_field = &found.columns()[position].field_type;
		let given = &given_field.value_type;
		let untyped_fits = *given_field == FieldType::optional_any()
			&& (rows.is_empty() || column.field_type.optional);
		if expected != given && !untyped_fits {
			return Err(internal_error!(
				"{} gave column {} as {:?}, expected {:?}",
				source,
				column.name,
				given,
				expected
			));
		}
		if expected != given {
			adopted.push((index, expected.clone()));
		}
		picks.push(position);
	}
	if found.columns().len() != picks.len() {
		return Err(internal_error!(
			"{} gave {} columns, expected {}",
			source,
			found.columns().len(),
			picks.len()
		));
	}
	let in_order = picks.iter().enumerate().all(|(index, position)| index == *position);
	let slots = picks
		.iter()
		.map(|position| Ok(RowSlot::Overlay(RowOverlayIndex::try_from(*position)?)))
		.collect::<Result<Vec<RowSlot>, ValueError>>()?;
	let rows = rows
		.into_iter()
		.map(|row| match (in_order, adopted.is_empty()) {
			(true, true) => row,
			(_, true) => overlay_row(slots.iter().map(|slot| row.value(*slot))),
			(_, false) => overlay_row(slots.iter().enumerate().map(|(index, slot)| {
				match adopted.iter().find(|(adopted_index, _)| *adopted_index == index) {
					Some((_, expected)) => row.value(*slot).adopt(expected),
					None => row.value(*slot),
				}
			})),
		})
		.collect::<Vec<_>>();
	reifydb_assertions! {
		layout.assert_rows(&rows);
	}
	Ok(rows.into())
}

#[cfg(test)]
mod tests;
