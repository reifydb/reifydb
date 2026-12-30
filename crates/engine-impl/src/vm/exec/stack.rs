// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	nesting_depth::NestingDepth,
	result_set::{
		ResultSet,
		enum_names::{EnumVariants, name_enums},
	},
	row::{layout::RowLayout, view::Row},
};
use reifydb_rql_evaluate::{
	memory::Held,
	stack::{Variable, rows_heap_size},
	tree::row::overlay_row,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, sumtype::SumTypeId, value_type::field::FieldType},
};

use crate::vm::{services::Services, vm::Vm};

struct EmitSink<'a, 'b> {
	services: &'a Arc<Services>,
	tx: &'a mut Transaction<'b>,
	result: &'a mut Vec<ResultSet>,
	column: &'a str,
}

impl Vm {
	pub(crate) fn exec_make_list(&mut self, count: usize) -> Result<(), ValueError> {
		let items = self.pop_scalars(count)?;
		let list = Value::list_literal(items);
		self.exec_push_const(&list)
	}

	pub(crate) fn exec_make_record(&mut self, fields: &[String]) -> Result<(), ValueError> {
		let count = fields.len();
		let values = self.pop_scalars(count)?;
		let record = record_value(fields, values);
		self.exec_push_const(&record)
	}

	fn pop_scalars(&mut self, count: usize) -> Result<Vec<Value>, ValueError> {
		let mut values = Vec::with_capacity(count);
		for _ in 0..count {
			let mut value = self.pop_value()?;
			while let Value::Any(inner) = value {
				value = *inner;
			}
			values.push(value);
		}
		values.reverse();
		NestingDepth::check(&values)?;
		Ok(values)
	}

	pub(crate) fn exec_push_const(&mut self, value: &Value) -> Result<(), ValueError> {
		self.stack.push(Variable::scalar(value.clone()));
		Ok(())
	}

	pub(crate) fn exec_push_none(&mut self) -> Result<(), ValueError> {
		self.stack.push(Variable::scalar(Value::none()));
		Ok(())
	}

	pub(crate) fn exec_pop(&mut self) -> Result<(), ValueError> {
		self.stack.pop()?;
		Ok(())
	}

	pub(crate) fn exec_dup(&mut self) -> Result<(), ValueError> {
		let value = self.stack.pop()?;
		let cloned = value.clone();
		self.stack.push(value);
		self.stack.push(cloned);
		Ok(())
	}

	pub(crate) fn exec_emit(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		result: &mut Vec<ResultSet>,
		column: &str,
	) -> Result<(), ValueError> {
		let Ok(value) = self.stack.pop() else {
			return Ok(());
		};
		let sink = EmitSink {
			services,
			tx,
			result,
			column,
		};
		match value {
			Variable::Rows {
				layout,
				rows,
			}
			| Variable::ForIterator {
				layout,
				rows,
				..
			} => self.emit_shared_rows(sink, &layout, rows),
			Variable::Scalar {
				value,
				field_type,
			} => self.emit_scalar(sink, value, field_type),
			Variable::Closure(_) => self.emit_closure(sink),
		}
	}

	fn emit_shared_rows(
		&mut self,
		sink: EmitSink<'_, '_>,
		layout: &RowLayout,
		rows: Arc<Vec<Row>>,
	) -> Result<(), ValueError> {
		let rows = Arc::unwrap_or_clone(rows);
		self.emit_rows(layout, rows, sink.services, sink.tx, sink.result)
	}

	fn emit_scalar(
		&mut self,
		sink: EmitSink<'_, '_>,
		value: Value,
		field_type: FieldType,
	) -> Result<(), ValueError> {
		let layout = single_column_layout(sink.column, &field_type)?;
		let rows = vec![overlay_row([value.clone()])];
		self.emit_rows(&layout, rows, sink.services, sink.tx, sink.result)?;
		let scalar = Variable::typed_scalar(value, field_type);
		let column = sink.column.to_string();
		let emitted = Some((scalar, column));
		self.emitted_scalar = emitted;
		Ok(())
	}

	fn emit_closure(&mut self, sink: EmitSink<'_, '_>) -> Result<(), ValueError> {
		let layout = RowLayout::overlay([(sink.column.to_string(), FieldType::none_only())])?;
		sink.result.push(ResultSet::new(&layout, vec![overlay_row([Value::none()])])?);
		self.emitted_scalar = Some((Variable::scalar(Value::none()), sink.column.to_string()));
		Ok(())
	}

	pub(crate) fn emit_rows(
		&mut self,
		layout: &RowLayout,
		rows: Vec<Row>,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		result: &mut Vec<ResultSet>,
	) -> Result<(), ValueError> {
		let (layout, rows) = named_enums(layout, rows, services, tx)?;
		let result_set = ResultSet::new(&layout, rows)?;
		let held = self.symbols.memory().hold(result_set_heap_size(&result_set));
		self.emitted_by_top_frame().push(held);
		result.push(result_set);
		self.emitted_scalar = None;
		Ok(())
	}

	fn emitted_by_top_frame(&mut self) -> &mut Vec<Held> {
		match self.frames.last_mut() {
			Some(frame) => &mut frame.emitted,
			None => &mut self.emitted,
		}
	}

	pub(crate) fn register_enums(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
	) -> Result<(), ValueError> {
		let ids = self.top_enum_ids();
		for id in ids {
			self.register_enum(services, tx, id)?;
		}
		self.scalar_enum_to_variant()
	}

	fn top_enum_ids(&self) -> Vec<SumTypeId> {
		match self.stack.peek() {
			Some(Variable::Rows {
				layout,
				..
			}) => layout.columns().iter().filter_map(|column| column.field_type.sumtype).collect(),
			Some(Variable::Scalar {
				field_type,
				..
			}) => field_type.sumtype.into_iter().collect(),
			_ => Vec::new(),
		}
	}

	fn register_enum(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		id: SumTypeId,
	) -> Result<(), ValueError> {
		if self.symbols.has_enum(id) {
			return Ok(());
		}
		let sumtype = services.catalog.get_sumtype(tx, id)?;
		if sumtype.variants.iter().any(|variant| !variant.fields.is_empty()) {
			return Ok(());
		}
		let namespace = services.catalog.get_namespace(tx, sumtype.namespace)?;
		let variants = sumtype.variants.into_iter().map(|variant| (variant.tag, variant.name)).collect();
		self.symbols.set_enum(id, format!("{}::{}", namespace.name(), sumtype.name), variants);
		Ok(())
	}

	fn scalar_enum_to_variant(&mut self) -> Result<(), ValueError> {
		let Some(Variable::Scalar {
			value,
			field_type: FieldType {
				sumtype: Some(id),
				..
			},
		}) = self.stack.peek()
		else {
			return Ok(());
		};
		let Some(named) = self.symbols.enum_variant(*id, value, "value")? else {
			return Ok(());
		};
		self.stack.pop()?;
		self.stack.push(Variable::scalar(named));
		Ok(())
	}
}

fn record_value(fields: &[String], values: Vec<Value>) -> Value {
	Value::record_literal(fields.iter().cloned().zip(values).collect())
}

fn result_set_heap_size(result_set: &ResultSet) -> usize {
	size_of::<ResultSet>() + size_of_val(result_set.layout.columns()) + rows_heap_size(&result_set.rows)
}

fn single_column_layout(column: &str, field_type: &FieldType) -> Result<RowLayout, ValueError> {
	RowLayout::overlay([(column.to_string(), field_type.clone())])
}

fn named_enums(
	layout: &RowLayout,
	rows: Vec<Row>,
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let mut names = EnumVariants::new();
	for id in layout.columns().iter().filter_map(|column| column.field_type.sumtype) {
		if names.contains_key(&id) {
			continue;
		}
		let sumtype = services.catalog.get_sumtype(tx, id)?;
		let namespace = services.catalog.get_namespace(tx, sumtype.namespace)?;
		let variants = sumtype.variants.iter().map(|variant| (variant.tag, variant.name.clone())).collect();
		names.insert(id, (format!("{}::{}", namespace.name(), sumtype.name), variants));
	}
	name_enums(layout, rows, &names)
}
