// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod partition;
pub mod table;
pub mod view;

use std::{
	borrow::Cow,
	sync::{Arc, LazyLock},
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::{EncodedBytes, SHAPE_HEADER_SIZE, SourceRowBuilder, read_storage_time},
		layout::RowLayout,
		shape::{RowFamily, RowShape, registered::RegisteredRowShape},
		view::{Row, RowSlot},
	},
};
use reifydb_model::{
	interface::{catalog::column::Column as CatalogColumn, evaluate::TargetColumn},
	internal_error,
	value::{
		cast::{cast_none, cast_scalar},
		write::check_digest_write_type,
	},
};
use reifydb_routine_abi::{registry::Routines, value_call::rows_layout};
use reifydb_rql_evaluate::{expression::context::EvalContext, stack::SymbolTable};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::{ConstraintKind, TypeError, ValueError},
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		datetime::DateTime,
		identity::IdentityId,
		partition::Partition,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use smallvec::SmallVec;

use crate::{error::FlowSinkError, txn::FlowGet};

static EMPTY_PARAMS: Params = Params::None;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowWrite {
	pub partition: Option<Partition>,
	pub row: RowNumber,
	pub key: EncodedKey,
	pub time: Option<DateTime>,
	pub previous: Option<DateTime>,
}

impl RowWrite {
	pub fn of(
		partition: Option<Partition>,
		row: RowNumber,
		key: EncodedKey,
		bytes: &[u8],
		previous: Option<DateTime>,
	) -> Self {
		Self {
			partition,
			row,
			key,
			time: read_storage_time(bytes),
			previous,
		}
	}
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RowWrites {
	pub changes: Vec<RowWrite>,
}

impl RowWrites {
	pub fn is_empty(&self) -> bool {
		self.changes.is_empty()
	}
}
static EMPTY_SYMBOL_TABLE: LazyLock<SymbolTable> = LazyLock::new(SymbolTable::new);
static EMPTY_ROUTINES: LazyLock<Routines> = LazyLock::new(Routines::empty);

#[derive(Debug, Clone)]
pub struct SinkRows<'r> {
	rows: Vec<&'r Row>,
	columns: Vec<SinkColumn>,
	stamps: Vec<Option<SinkColumn>>,
}

#[derive(Debug, Clone)]
pub enum SinkColumn {
	Input(RowSlot),
	Replaced(Arc<[Value]>),
}

impl<'r> SinkRows<'r> {
	pub fn of(rows: &'r [Row], slots: Vec<RowSlot>) -> Self {
		Self {
			rows: rows.iter().collect(),
			columns: slots.into_iter().map(SinkColumn::Input).collect(),
			stamps: vec![None; SystemColumn::ALL.len()],
		}
	}

	pub fn len(&self) -> usize {
		self.rows.len()
	}

	pub fn is_empty(&self) -> bool {
		self.rows.is_empty()
	}

	pub fn value(&self, row: usize, column: usize) -> Cow<'_, Value> {
		self.columns[column].value(self.rows[row], row)
	}

	pub fn replaced(&self, columns: Vec<(usize, Vec<Value>)>) -> SinkRows<'r> {
		let mut replaced = self.clone();
		for (column, values) in columns {
			replaced.columns[column] = SinkColumn::Replaced(values.into());
		}
		replaced
	}

	pub fn push_column(&mut self, values: Vec<Value>) {
		self.columns.push(SinkColumn::Replaced(values.into()));
	}

	pub fn retain(&self, picks: &[usize]) -> SinkRows<'r> {
		SinkRows {
			rows: picks.iter().map(|&row| self.rows[row]).collect(),
			columns: self.columns.iter().map(|column| column.retain(picks)).collect(),
			stamps: self
				.stamps
				.iter()
				.map(|stamp| stamp.as_ref().map(|column| column.retain(picks)))
				.collect(),
		}
	}

	pub fn datetime(&self, row: usize, column: SystemColumn) -> Option<DateTime> {
		match self.stamp(row, column)?.as_ref() {
			Value::DateTime(at) => Some(*at),
			_ => None,
		}
	}

	pub fn row_numbers(&self) -> Result<Vec<RowNumber>, ValueError> {
		(0..self.len())
			.map(|row_idx| match self.stamp(row_idx, SystemColumn::RowNumbers).as_deref() {
				Some(Value::Uint64(row)) => Ok(RowNumber(*row)),
				_ => Err(ValueError::from(FlowSinkError::MissingSystemColumn {
					column: "row_number",
					row_idx,
				})),
			})
			.collect()
	}

	pub fn set_row_numbers(&mut self, rows: &[RowNumber]) {
		self.stamps[stamp_index(SystemColumn::RowNumbers)] =
			Some(SinkColumn::Replaced(rows.iter().map(|row| Value::Uint64(row.0)).collect()));
	}

	pub fn emitted(&self, columns: &[CatalogColumn], layout: &RowLayout) -> Vec<Row> {
		let picks: Vec<(Option<&SinkColumn>, ValueType)> = layout
			.columns()
			.iter()
			.map(|column| match SystemColumn::from_name(&column.name) {
				Some(system) => (self.stamps[stamp_index(system)].as_ref(), system.ty()),
				None => (
					columns.iter()
						.position(|found| found.name == column.name)
						.map(|index| &self.columns[index]),
					column.field_type.value_type.clone(),
				),
			})
			.collect();
		self.rows
			.iter()
			.enumerate()
			.map(|(row_idx, row)| {
				let overlay = picks
					.iter()
					.map(|(column, value_type)| match column {
						Some(column) => column.value(row, row_idx).into_owned(),
						None => Value::none_of(value_type.clone()),
					})
					.collect();
				Row::new(SmallVec::new(), overlay)
			})
			.collect()
	}

	fn stamp(&self, row: usize, column: SystemColumn) -> Option<Cow<'_, Value>> {
		self.stamps[stamp_index(column)].as_ref().map(|stamp| stamp.value(self.rows[row], row))
	}
}

impl SinkColumn {
	fn value<'a>(&'a self, row: &'a Row, row_idx: usize) -> Cow<'a, Value> {
		match self {
			SinkColumn::Input(slot) => slot_value(row, *slot),
			SinkColumn::Replaced(values) => Cow::Borrowed(&values[row_idx]),
		}
	}

	fn retain(&self, picks: &[usize]) -> SinkColumn {
		match self {
			SinkColumn::Input(slot) => SinkColumn::Input(*slot),
			SinkColumn::Replaced(values) => {
				SinkColumn::Replaced(picks.iter().map(|&row| values[row].clone()).collect())
			}
		}
	}
}

fn slot_value(row: &Row, slot: RowSlot) -> Cow<'_, Value> {
	match slot {
		RowSlot::Overlay(index) => Cow::Borrowed(&row.overlay()[usize::from(index)]),
		slot => Cow::Owned(row.value(slot)),
	}
}

fn stamp_index(column: SystemColumn) -> usize {
	SystemColumn::ALL.iter().position(|found| *found == column).unwrap_or(0)
}

pub struct SinkPlan {
	layout: RowLayout,
	sources: Vec<Option<RowSlot>>,
	stamps: Vec<Option<RowSlot>>,
}

impl SinkPlan {
	fn new(layout: RowLayout, columns: &[CatalogColumn]) -> Self {
		let sources = columns
			.iter()
			.map(|column| {
				layout.user_columns()
					.filter(|input| input.name == column.name)
					.last()
					.map(|input| input.slot)
			})
			.collect();
		let stamps = SystemColumn::ALL
			.iter()
			.map(|system| {
				layout.columns()
					.iter()
					.find(|found| found.name == system.name())
					.map(|found| found.slot)
			})
			.collect();
		Self {
			layout,
			sources,
			stamps,
		}
	}
}

pub fn sink_rows<'r>(
	plan: &mut Option<SinkPlan>,
	object: &str,
	layout: &RowLayout,
	rows: &'r [Row],
	columns: &[CatalogColumn],
	runtime_context: &RuntimeContext,
) -> Result<SinkRows<'r>, ValueError> {
	let layout = rows_layout(layout, rows)?;
	let plan = match plan {
		Some(plan) if plan.layout == layout => plan,
		slot => slot.insert(SinkPlan::new(layout, columns)),
	};
	let statement = StatementContext {
		time: runtime_context.clock.now(),
	};
	let session = EvalContext {
		params: &EMPTY_PARAMS,
		symbols: &EMPTY_SYMBOL_TABLE,
		routines: &EMPTY_ROUTINES,
		runtime_context,
		statement: &statement,
		identity: IdentityId::system(),
		target: None,
		take: None,
	};
	let mut ctx = session.with_eval_empty();
	let mut replaced: Vec<Option<Vec<Value>>> = vec![None; columns.len()];
	for (row_idx, row) in rows.iter().enumerate() {
		for ((column, slot), values) in columns.iter().zip(&plan.sources).zip(&mut replaced) {
			let Some(slot) = slot else {
				if !column.constraint.is_optional() {
					return Err(none_not_allowed(object, column));
				}
				values.get_or_insert_default().push(Value::none_of(column.constraint.get_type()));
				continue;
			};
			let value = slot_value(row, *slot);
			match (coerce_value(&mut ctx, object, &value, column)?, values) {
				(None, None) => {}
				(None, Some(values)) => values.push(value.into_owned()),
				(Some(coerced), values) => values
					.get_or_insert_with(|| {
						rows[..row_idx].iter().map(|row| row.value(*slot)).collect()
					})
					.push(coerced),
			}
		}
	}
	Ok(SinkRows {
		rows: rows.iter().collect(),
		columns: replaced
			.into_iter()
			.zip(&plan.sources)
			.map(|(values, slot)| match (values, slot) {
				(None, Some(slot)) => SinkColumn::Input(*slot),
				(values, _) => SinkColumn::Replaced(values.unwrap_or_default().into()),
			})
			.collect(),
		stamps: plan.stamps.iter().map(|slot| slot.map(SinkColumn::Input)).collect(),
	})
}

fn none_not_allowed(object: &str, column: &CatalogColumn) -> ValueError {
	let column_type = column.constraint.get_type();
	TypeError::ConstraintViolation {
		message: format!(
			"Cannot insert none into non-optional column {}.{} of type {}. Declare the column as Option({}) to allow none values.",
			object, column.name, column_type, column_type
		),
		kind: ConstraintKind::NoneNotAllowed {
			column_type,
		},
		fragment: Fragment::internal(&column.name),
	}
	.into()
}

fn coerce_value(
	ctx: &mut EvalContext<'_>,
	object: &str,
	value: &Value,
	column: &CatalogColumn,
) -> Result<Option<Value>, ValueError> {
	if value.is_none() && !column.constraint.is_optional() {
		return Err(none_not_allowed(object, column));
	}
	let target = column.constraint.get_type();
	let actual = value.get_type();
	if actual == target {
		return Ok(None);
	}
	match value {
		Value::None {
			inner,
		} => return cast_none(inner.clone(), &target, &|| Fragment::internal(&column.name)).map(Some),
		Value::DictionaryId(..) if column.dictionary_id.is_some() => return Ok(None),
		_ => {}
	}
	let fragment = Fragment::internal(&column.name);
	check_digest_write_type(
		&value.get_type(),
		&TypeSpec {
			value_type: column.constraint.get_type(),
			optional: column.constraint.is_optional(),
		},
		&fragment,
	)?;
	ctx.target = Some(TargetColumn::of_column(None, column));
	cast_scalar(&*ctx, value.clone(), target, &fragment).map(Some)
}

pub fn encode_rows(
	shape: &RegisteredRowShape,
	columns: &[CatalogColumn],
	rows: &SinkRows<'_>,
) -> Result<Vec<EncodedBytes>, ValueError> {
	let picks = shape
		.field_names()
		.map(|name| {
			columns.iter()
				.position(|column| column.name == name)
				.ok_or_else(|| internal_error!("shape field {} is not a sink column", name))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	let encode = Encode {
		shape: shape.shape(),
		picks: &picks,
		rows,
	};
	match shape.family() {
		RowFamily::Table => encode.all(|| shape.allocate_table()),
		RowFamily::Series => encode.all(|| shape.allocate_series()),
		RowFamily::RingBuffer => encode.all(|| shape.allocate_ringbuffer()),
		RowFamily::Queue => encode.all(|| shape.allocate_queue()),
		other => Err(ValueError::from(FlowSinkError::NotASourceFamily {
			family: format!("{:?}", other),
		})),
	}
}

struct Encode<'a> {
	shape: &'a RowShape,
	picks: &'a [usize],
	rows: &'a SinkRows<'a>,
}

impl Encode<'_> {
	fn all<B: SourceRowBuilder>(&self, allocate: impl Fn() -> B) -> Result<Vec<EncodedBytes>, ValueError> {
		(0..self.rows.len())
			.map(|row_idx| {
				let mut encoded = allocate();
				for (index, &pick) in self.picks.iter().enumerate() {
					self.shape.set_value(&mut encoded, index, &self.rows.value(row_idx, pick))?;
				}
				let time = self.rows.datetime(row_idx, SystemColumn::Time).ok_or_else(|| {
					ValueError::from(FlowSinkError::MissingSystemColumn {
						column: "time",
						row_idx,
					})
				})?;
				encoded.set_time(time);
				Ok(encoded.freeze_bytes())
			})
			.collect()
	}
}

pub fn stored_presence<T: FlowGet + ?Sized>(
	txn: &mut T,
	rows: &[(EncodedKey, Option<EncodedKey>)],
) -> Result<Vec<bool>, ValueError> {
	if rows.is_empty() {
		return Ok(Vec::new());
	}
	let mut reads = Vec::with_capacity(rows.len() * 2);
	for (post, pre) in rows {
		reads.push(post.clone());
		if let Some(pre) = pre {
			reads.push(pre.clone());
		}
	}
	let mut stored = txn.get(&reads)?.into_iter().map(|row| row.is_some_and(|row| row.len() >= SHAPE_HEADER_SIZE));
	Ok(rows.iter()
		.map(|(_, pre)| {
			let post = stored.next().unwrap_or(false);
			let pre = pre.is_some() && stored.next().unwrap_or(false);
			post || pre
		})
		.collect())
}

#[cfg(test)]
mod tests;
