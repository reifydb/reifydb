// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashSet},
	mem::size_of,
};

use indexmap::{IndexMap, IndexSet};
use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
use reifydb_core::{key::operator::state::group::GroupId, metrics::heap::HeapSize};
use reifydb_macro::operator_state;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{Value, datetime::DateTime, row_number::RowNumber, value_type::type_spec::TypeSpec},
};
use serde::{Deserialize, Serialize};

use crate::operator::take::stored_constraint;

#[operator_state]
#[derive(Debug, Clone)]
pub(crate) struct DistinctLayout {
	names: Vec<String>,
	types: Vec<TypeSpec>,
}

impl HeapSize for DistinctLayout {
	fn heap_size(&self) -> usize {
		self.names.heap_size() + self.types.capacity() * size_of::<TypeSpec>()
	}
}

#[operator_state]
#[derive(Debug, Clone)]
pub(crate) struct SerializedRow {
	number: RowNumber,
	created_at: DateTime,
	updated_at: DateTime,
	time: DateTime,
	width: u32,

	#[serde(with = "serde_bytes")]
	body: Vec<u8>,
}

impl HeapSize for SerializedRow {
	fn heap_size(&self) -> usize {
		self.body.capacity()
	}
}

impl DistinctLayout {
	pub(crate) fn new() -> Self {
		Self {
			names: Vec::new(),
			types: Vec::new(),
		}
	}

	fn shape(&self, width: usize) -> RowShape {
		let fields = self.names[..width]
			.iter()
			.zip(&self.types[..width])
			.map(|(name, typ)| RowShapeField::new(name.clone(), stored_constraint(typ)))
			.collect();
		RowShape::new(RowFamily::Pod, fields)
	}

	pub(crate) fn encode(
		&self,
		number: RowNumber,
		values: &[Value],
		stamps: [Option<DateTime>; 3],
	) -> Result<SerializedRow, ValueError> {
		let shape = self.shape(values.len());
		let mut body = shape.allocate_pod();
		shape.set_values(&mut body, values)?;
		let [created_at, updated_at, time] = stamps.map(Option::unwrap_or_default);
		Ok(SerializedRow {
			number,
			created_at,
			updated_at,
			time,
			width: values.len() as u32,
			body: body.freeze().as_slice().to_vec(),
		})
	}

	pub(crate) fn decode(&self, row: &SerializedRow) -> Vec<Value> {
		let width = row.width as usize;
		let shape = self.shape(width);
		self.types
			.iter()
			.enumerate()
			.map(|(index, typ)| match index < width {
				true => match shape.get_value(&row.body, index) {
					Value::None {
						..
					} => Value::none_of(typ.value_type.clone()),
					value => value,
				},
				false => Value::none_of(typ.value_type.clone()),
			})
			.collect()
	}

	pub(crate) fn position(&self, name: &str) -> Option<usize> {
		self.names.iter().position(|known| known == name)
	}

	pub(crate) fn update_from_columns(&mut self, columns: &[(String, TypeSpec)]) -> bool {
		if columns.is_empty() {
			return false;
		}

		if self.names.is_empty() {
			self.names = columns.iter().map(|(name, _)| name.clone()).collect();
			self.types = columns.iter().map(|(_, typ)| typ.clone()).collect();
			return true;
		}

		let mut changed = false;
		for (i, (name, new_type)) in columns.iter().enumerate() {
			if i < self.types.len() {
				if !self.types[i].optional && new_type.optional {
					self.types[i] = new_type.clone();
					changed = true;
				}
			} else {
				self.types.push(new_type.clone());
				self.names.push(name.clone());
				changed = true;
			}
		}
		changed
	}
}

impl SerializedRow {
	pub(crate) fn stamps(&self) -> [Value; 3] {
		[Value::DateTime(self.created_at), Value::DateTime(self.updated_at), Value::DateTime(self.time)]
	}
}

#[operator_state]
#[derive(Debug, Clone)]
pub(crate) struct DistinctEntry {
	pub(crate) rows: BTreeMap<RowNumber, SerializedRow>,
}

impl HeapSize for DistinctEntry {
	fn heap_size(&self) -> usize {
		self.rows.heap_size()
	}
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct DistinctState {
	pub(crate) entries: IndexMap<Hash128, DistinctEntry>,

	pub(crate) layout: DistinctLayout,

	pub(crate) dirty: HashSet<(Hash128, RowNumber)>,

	pub(crate) loaded: HashSet<(Hash128, RowNumber)>,

	pub(crate) layout_changed: bool,

	pub(crate) withdrawn: IndexSet<GroupId>,
}

impl Default for DistinctState {
	fn default() -> Self {
		Self {
			entries: IndexMap::new(),
			layout: DistinctLayout::new(),
			dirty: HashSet::new(),
			loaded: HashSet::new(),
			layout_changed: false,
			withdrawn: IndexSet::new(),
		}
	}
}

impl HeapSize for DistinctState {
	fn heap_size(&self) -> usize {
		self.entries.capacity() * (size_of::<Hash128>() + size_of::<DistinctEntry>())
			+ self.entries.values().map(HeapSize::heap_size).sum::<usize>()
			+ self.layout.heap_size()
			+ self.dirty.heap_size()
			+ self.loaded.heap_size()
			+ self.withdrawn.capacity() * size_of::<GroupId>()
	}
}
