// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};
use reifydb_core::interface::change::{Change, Diff};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowKey {
	pub columns: Vec<String>,

	pub include_time: bool,
}

impl RowKey {
	pub fn columns(names: impl IntoIterator<Item = impl Into<String>>) -> Self {
		Self {
			columns: names.into_iter().map(Into::into).collect(),
			include_time: false,
		}
	}

	pub fn with_time(mut self) -> Self {
		self.include_time = true;
		self
	}
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct OutputKey(pub Vec<Value>);

impl OutputKey {
	pub fn new(values: Vec<Value>) -> Self {
		Self(values)
	}

	pub fn as_slice(&self) -> &[Value] {
		&self.0
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaterializedRow {
	pub columns: BTreeMap<String, Value>,

	pub time: Option<DateTime>,
}

impl MaterializedRow {
	pub fn new() -> Self {
		Self {
			columns: BTreeMap::new(),
			time: None,
		}
	}

	pub fn from_pairs<I, K>(pairs: I) -> Self
	where
		I: IntoIterator<Item = (K, Value)>,
		K: Into<String>,
	{
		Self {
			columns: pairs.into_iter().map(|(k, v)| (k.into(), v)).collect(),
			time: None,
		}
	}

	pub fn at(mut self, time: Option<DateTime>) -> Self {
		self.time = time;
		self
	}

	pub fn get(&self, name: &str) -> Option<&Value> {
		self.columns.get(name)
	}

	pub fn set(&mut self, name: impl Into<String>, value: Value) {
		self.columns.insert(name.into(), value);
	}
}

impl Default for MaterializedRow {
	fn default() -> Self {
		Self::new()
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaterializedView {
	pub rows: BTreeMap<OutputKey, MaterializedRow>,
	pub columns: Vec<String>,

	pub incoherent: Vec<String>,
}

impl MaterializedView {
	pub fn empty() -> Self {
		Self {
			rows: BTreeMap::new(),
			columns: Vec::new(),
			incoherent: Vec::new(),
		}
	}

	pub fn fold(&mut self, change: &Change, layout: Option<&RowLayout>) {
		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => {
					for (key, row) in self.rows_of(layout, post) {
						if self.rows.insert(key.clone(), row).is_some() {
							self.incoherent.push(format!(
								"insert of row {key:?} that already existed"
							));
						}
					}
				}
				Diff::Update {
					pre,
					post,
					..
				} => {
					for (key, _) in self.rows_of(layout, pre) {
						if self.rows.remove(&key).is_none() {
							self.incoherent.push(format!(
								"update whose pre row {key:?} is absent"
							));
						}
					}
					for (key, row) in self.rows_of(layout, post) {
						if self.rows.insert(key.clone(), row).is_some() {
							self.incoherent.push(format!(
								"update whose post row {key:?} overwrote a live row"
							));
						}
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					for (key, _) in self.rows_of(layout, pre) {
						if self.rows.remove(&key).is_none() {
							self.incoherent.push(format!("remove of absent row {key:?}"));
						}
					}
				}
			}
		}
	}

	fn rows_of(&mut self, layout: Option<&RowLayout>, rows: &[Row]) -> Vec<(OutputKey, MaterializedRow)> {
		let layout = layout.unwrap_or_else(|| panic!("a folded change needs the output layout of its subject"));
		let layout = rows_layout(layout, rows)
			.unwrap_or_else(|error| panic!("the rows of a change have no layout: {error}"));
		let user: Vec<&LayoutColumn> = layout
			.columns()
			.iter()
			.filter(|column| SystemColumn::from_name(&column.name).is_none())
			.collect();
		let names: Vec<String> = user.iter().map(|column| column.name.clone()).collect();
		if self.columns.is_empty() {
			self.columns = names.clone();
		}
		let slot_of = |column: SystemColumn| {
			layout.columns().iter().find(|found| found.name == column.name()).map(|found| found.slot)
		};
		let number_slot = slot_of(SystemColumn::RowNumbers)
			.unwrap_or_else(|| panic!("a change batch must carry its row numbers"));
		let time_slot = slot_of(SystemColumn::Time);
		rows.iter()
			.map(|stored| {
				let number = match stored.value(number_slot) {
					Value::Uint64(number) => number,
					other => panic!("a change row number must be a uint64, got {other:?}"),
				};
				let time = time_slot.and_then(|slot| match stored.value(slot) {
					Value::DateTime(time) => Some(time),
					_ => None,
				});
				let values = user.iter().map(|column| match stored.value(column.slot) {
					Value::None {
						..
					} => Value::none_of(none_type(&column.field_type)),
					value => value,
				});
				let row = MaterializedRow::from_pairs(names.iter().cloned().zip(values)).at(time);
				(OutputKey::new(vec![Value::Uint64(number)]), row)
			})
			.collect()
	}

	pub fn rekey(&self, key: &RowKey) -> MaterializedView {
		let mut out = MaterializedView::empty();
		out.columns = self.columns.clone();
		out.incoherent = self.incoherent.clone();
		for row in self.rows.values() {
			let mut values: Vec<Value> = key
				.columns
				.iter()
				.map(|name| row.get(name).cloned().unwrap_or(Value::Bool(false)))
				.collect();

			if key.include_time {
				let Some(time) = row.time else {
					out.incoherent.push(format!(
						"a published row carries no event time, so it cannot be keyed by one: {row:?}"
					));
					continue;
				};
				values.push(Value::DateTime(time));
			}

			let key = OutputKey::new(values);
			if let Some(replaced) = out.rows.insert(key.clone(), row.clone()) {
				out.incoherent.push(format!("two published rows share the key {key:?}: {replaced:?}"));
			}
		}
		out
	}

	pub fn projected(&self, indices: &[usize]) -> Vec<Vec<Value>> {
		let mut out: Vec<Vec<Value>> = self
			.rows
			.values()
			.map(|row| {
				indices.iter()
					.map(|i| {
						let name = self.columns.get(*i).unwrap_or_else(|| {
							panic!(
								"projection asked for column {i} but the operator only \
								 published {}: {:?}",
								self.columns.len(),
								self.columns
							)
						});
						row.get(name)
							.unwrap_or_else(|| {
								panic!("column {name:?} is absent from a published row")
							})
							.clone()
					})
					.collect()
			})
			.collect();
		out.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
		out
	}

	pub fn len(&self) -> usize {
		self.rows.len()
	}

	pub fn is_empty(&self) -> bool {
		self.rows.is_empty()
	}

	pub fn insert(&mut self, key: OutputKey, row: MaterializedRow) {
		self.rows.insert(key, row);
	}

	pub fn remove(&mut self, key: &OutputKey) -> Option<MaterializedRow> {
		self.rows.remove(key)
	}

	pub fn get(&self, key: &OutputKey) -> Option<&MaterializedRow> {
		self.rows.get(key)
	}
}

impl Default for MaterializedView {
	fn default() -> Self {
		Self::empty()
	}
}

fn none_type(field_type: &FieldType) -> ValueType {
	let mut value_type = field_type.value_type.clone().unwrap_or(ValueType::Any);
	while let ValueType::Option(inner) = value_type {
		value_type = *inner;
	}
	match value_type {
		ValueType::Tuple(_) => ValueType::Any,
		other => other,
	}
}

#[cfg(test)]
mod tests;
