// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod partition;
pub mod table;
pub mod view;

use std::sync::LazyLock;

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::{EncodedBytes, SHAPE_HEADER_SIZE, SourceRowBuilder, read_created_at, read_storage_time},
		layout::RowLayout,
		shape::{RowFamily, RowShape},
		view::{Row, RowSlot},
	},
};
use reifydb_core::{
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
pub struct SinkRows {
	pub values: Vec<Vec<Value>>,
	stamps: Vec<Vec<Value>>,
}

impl SinkRows {
	pub fn len(&self) -> usize {
		self.values.len()
	}

	pub fn is_empty(&self) -> bool {
		self.values.is_empty()
	}

	pub fn stamp(&self, row: usize, column: SystemColumn) -> Option<&Value> {
		let value = &self.stamps[row][stamp_index(column)];
		match value {
			Value::None {
				..
			} => None,
			value => Some(value),
		}
	}

	pub fn datetime(&self, row: usize, column: SystemColumn) -> Option<DateTime> {
		match self.stamp(row, column) {
			Some(Value::DateTime(at)) => Some(*at),
			_ => None,
		}
	}

	pub fn row_numbers(&self) -> Result<Vec<RowNumber>, ValueError> {
		(0..self.len())
			.map(|row_idx| match self.stamp(row_idx, SystemColumn::RowNumbers) {
				Some(Value::Uint64(row)) => Ok(RowNumber(*row)),
				_ => Err(ValueError::from(FlowSinkError::MissingSystemColumn {
					column: "row_number",
					row_idx,
				})),
			})
			.collect()
	}

	pub fn set_created_at(&mut self, created: &[DateTime]) {
		let index = stamp_index(SystemColumn::CreatedAt);
		for (stamps, at) in self.stamps.iter_mut().zip(created) {
			stamps[index] = Value::DateTime(*at);
		}
	}

	pub fn set_row_numbers(&mut self, rows: &[RowNumber]) {
		let index = stamp_index(SystemColumn::RowNumbers);
		for (stamps, row) in self.stamps.iter_mut().zip(rows) {
			stamps[index] = Value::Uint64(row.0);
		}
	}

	pub fn with_values(self, values: Option<Vec<Vec<Value>>>) -> SinkRows {
		match values {
			Some(values) => SinkRows {
				values,
				stamps: self.stamps,
			},
			None => self,
		}
	}

	pub fn retain(&self, picks: &[usize]) -> SinkRows {
		SinkRows {
			values: picks.iter().map(|&row| self.values[row].clone()).collect(),
			stamps: picks.iter().map(|&row| self.stamps[row].clone()).collect(),
		}
	}

	pub fn emitted(&self, columns: &[CatalogColumn], layout: &RowLayout) -> Vec<Row> {
		let picks: Vec<(Option<usize>, Option<usize>, ValueType)> = layout
			.columns()
			.iter()
			.map(|column| match SystemColumn::from_name(&column.name) {
				Some(system) => (None, Some(stamp_index(system)), system.ty()),
				None => (
					columns.iter().position(|found| found.name == column.name),
					None,
					column.field_type.value_type.clone(),
				),
			})
			.collect();
		self.values
			.iter()
			.zip(&self.stamps)
			.map(|(values, stamps)| {
				let overlay = picks
					.iter()
					.map(|(user, stamp, value_type)| match (user, stamp) {
						(Some(index), _) => values[*index].clone(),
						(None, Some(index)) => stamps[*index].clone(),
						(None, None) => Value::none_of(value_type.clone()),
					})
					.collect();
				Row::new(SmallVec::new(), overlay)
			})
			.collect()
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

pub fn sink_rows(
	plan: &mut Option<SinkPlan>,
	object: &str,
	layout: &RowLayout,
	rows: &[Row],
	columns: &[CatalogColumn],
	runtime_context: &RuntimeContext,
) -> Result<SinkRows, ValueError> {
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
	let mut values = Vec::with_capacity(rows.len());
	let mut stamped = Vec::with_capacity(rows.len());
	for row in rows {
		values.push(columns
			.iter()
			.zip(&plan.sources)
			.map(|(column, slot)| match slot {
				Some(slot) => coerce_value(&mut ctx, object, row.value(*slot), column),
				None if !column.constraint.is_optional() => Err(none_not_allowed(object, column)),
				None => Ok(Value::none_of(column.constraint.get_type())),
			})
			.collect::<Result<Vec<_>, ValueError>>()?);
		stamped.push(SystemColumn::ALL
			.iter()
			.zip(&plan.stamps)
			.map(|(system, slot)| match slot {
				Some(slot) => row.value(*slot),
				None => Value::none_of(system.ty()),
			})
			.collect());
	}
	Ok(SinkRows {
		values,
		stamps: stamped,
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
	value: Value,
	column: &CatalogColumn,
) -> Result<Value, ValueError> {
	if value.is_none() && !column.constraint.is_optional() {
		return Err(none_not_allowed(object, column));
	}
	let target = column.constraint.get_type();
	let actual = value.get_type();
	if actual == target {
		return Ok(value);
	}
	match value {
		Value::None {
			inner,
		} => return cast_none(inner, &target, &|| Fragment::internal(&column.name)),
		Value::DictionaryId(..) if column.dictionary_id.is_some() => return Ok(value),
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
	cast_scalar(&*ctx, value, target, &fragment)
}

pub fn encode_rows(
	shape: &RowShape,
	columns: &[CatalogColumn],
	stored: &[Vec<Value>],
	rows: &SinkRows,
	created: Option<&[DateTime]>,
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
		shape,
		picks: &picks,
		stored,
		rows,
		created,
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
	stored: &'a [Vec<Value>],
	rows: &'a SinkRows,
	created: Option<&'a [DateTime]>,
}

impl Encode<'_> {
	fn all<B: SourceRowBuilder>(&self, allocate: impl Fn() -> B) -> Result<Vec<EncodedBytes>, ValueError> {
		self.stored
			.iter()
			.enumerate()
			.map(|(row_idx, values)| {
				let mut encoded = allocate();
				for (index, &pick) in self.picks.iter().enumerate() {
					self.shape.set_value(&mut encoded, index, &values[pick])?;
				}
				let created_at = match self.created {
					Some(created) => created.get(row_idx).copied(),
					None => self.rows.datetime(row_idx, SystemColumn::CreatedAt),
				}
				.ok_or_else(|| {
					ValueError::from(FlowSinkError::MissingSystemColumn {
						column: "created_at",
						row_idx,
					})
				})?;
				let updated_at =
					self.rows.datetime(row_idx, SystemColumn::UpdatedAt).ok_or_else(|| {
						ValueError::from(FlowSinkError::MissingSystemColumn {
							column: "updated_at",
							row_idx,
						})
					})?;
				encoded.set_timestamps(created_at, updated_at);
				if let Some(time) = self.rows.datetime(row_idx, SystemColumn::Time) {
					encoded.set_time(time);
				}
				Ok(encoded.freeze_bytes())
			})
			.collect()
	}
}

pub fn stored_created_at<T: FlowGet + ?Sized>(
	txn: &mut T,
	rows: &[(EncodedKey, Option<EncodedKey>)],
) -> Result<Vec<Option<DateTime>>, ValueError> {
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
	let mut stored = txn.get(&reads)?.into_iter().map(|row| {
		row.filter(|row| row.len() >= SHAPE_HEADER_SIZE)
			.map(|row| read_created_at(&row))
			.filter(|c| !c.is_epoch())
	});
	Ok(rows.iter()
		.map(|(_, pre)| {
			let post = stored.next().flatten();
			let pre = pre.as_ref().and_then(|_| stored.next().flatten());
			post.or(pre)
		})
		.collect())
}

#[cfg(test)]
mod tests;
