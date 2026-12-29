// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_model::interface::catalog::dictionary::Dictionary;
use reifydb_rql_evaluate::{
	expression::context::EvalContext,
	tree::{Layout, row::RowExpr},
};
use reifydb_rql_expression::Expression;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	error::FlowSinkError,
	operator::{
		dictionary::binder::{Binder, collect_mentions, id_name, literal_name},
		source::{decode_ids, decoded_type, dictionary_column},
	},
	txn::{Find, Resolve},
};

mod binder;

pub(crate) struct DictionaryBinding {
	layout: RowLayout,
	expressions: Vec<Expression>,
	ids: Vec<usize>,
	literals: Vec<(usize, Value)>,
	absent: Vec<bool>,
	decoded: Vec<usize>,
}

struct Bound {
	canonical: DictionaryBinding,
	dictionaries: HashMap<usize, Dictionary>,
	bindings: HashMap<Vec<bool>, Binding>,
}

struct Binding {
	binding: DictionaryBinding,
	dictionaries: HashMap<usize, Dictionary>,
	exprs: Vec<RowExpr>,
}

pub(crate) struct BoundExpressions {
	expressions: Vec<Expression>,
	passing: bool,
	bound: Option<Bound>,
}

impl BoundExpressions {
	pub(crate) fn new(expressions: Vec<Expression>, passing: bool) -> Self {
		Self {
			expressions,
			passing,
			bound: None,
		}
	}

	pub(crate) fn expressions(&self) -> &[Expression] {
		&self.expressions
	}

	pub(crate) fn bind<T: Find + ?Sized>(
		&mut self,
		txn: &mut T,
		literals: &mut Option<BoundLiterals>,
		layout: &RowLayout,
		ctx: &EvalContext,
	) -> Result<(), ValueError> {
		if !self.bound.as_ref().is_some_and(|bound| bound.canonical.layout == *layout) {
			let canonical = DictionaryBinding::new(layout, &self.expressions, self.passing, &[], &[])?;
			let dictionaries = canonical.dictionaries(txn)?;
			self.bound = Some(Bound {
				canonical,
				dictionaries,
				bindings: HashMap::new(),
			});
			*literals = None;
		}
		let bound = self.bound.as_mut().expect("the binding was set above");
		if literals.is_none() {
			*literals = Some(bound.canonical.bind_literals(txn, &bound.dictionaries)?);
		}
		let absent = &literals.as_ref().expect("the literals were bound above").absent;
		if !bound.bindings.contains_key(absent) {
			let binding = DictionaryBinding::new(
				layout,
				&self.expressions,
				self.passing,
				&bound.canonical.literals,
				absent,
			)?;
			let dictionaries = binding.dictionaries(txn)?;
			let extended = binding.extended_layout(&dictionaries)?;
			let exprs = binding
				.expressions
				.iter()
				.map(|expression| RowExpr::bind(expression, &extended, ctx))
				.collect::<Result<Vec<_>, ValueError>>()?;
			bound.bindings.insert(
				absent.clone(),
				Binding {
					binding,
					dictionaries,
					exprs,
				},
			);
		}
		Ok(())
	}

	pub(crate) fn exprs(&self, literals: &BoundLiterals) -> &[RowExpr] {
		self.bound
			.as_ref()
			.and_then(|bound| bound.bindings.get(&literals.absent))
			.map(|binding| binding.exprs.as_slice())
			.unwrap_or_default()
	}

	pub(crate) fn rows<T: Resolve + ?Sized>(
		&self,
		txn: &mut T,
		literals: &BoundLiterals,
		rows: &[Row],
	) -> Result<Vec<Row>, ValueError> {
		let binding = self
			.bound
			.as_ref()
			.and_then(|bound| bound.bindings.get(&literals.absent))
			.expect("rows are extended after bind");
		binding.binding.rows(txn, &binding.dictionaries, literals, rows)
	}
}

pub(crate) struct BoundLiterals {
	ids: Vec<Option<DictionaryEntryId>>,
	absent: Vec<bool>,
}

impl DictionaryBinding {
	pub(crate) fn new(
		layout: &RowLayout,
		expressions: &[Expression],
		passing: bool,
		literals: &[(usize, Value)],
		absent: &[bool],
	) -> Result<Self, ValueError> {
		let mut dictionary_columns = HashMap::new();
		for (index, column) in layout.columns().iter().enumerate() {
			if let Some(dictionary) = dictionary_column(&column.field_type) {
				dictionary_columns.insert(index, dictionary);
			}
		}
		let columns = Layout::of(layout);
		let mut binder = Binder {
			columns: &columns,
			dictionary_columns: &dictionary_columns,
			ids: Vec::new(),
			literals: literals.to_vec(),
			absent,
		};
		let expressions: Vec<Expression> =
			expressions.iter().map(|expression| binder.top(expression, passing)).collect();
		let (ids, literals) = (binder.ids, binder.literals);
		let mut mentioned = HashSet::new();
		if !dictionary_columns.is_empty() {
			for expression in &expressions {
				collect_mentions(expression, &mut mentioned);
			}
		}
		let mut decoded: Vec<usize> = dictionary_columns
			.keys()
			.copied()
			.filter(|index| mentioned.contains(layout.columns()[*index].name.as_str()))
			.collect();
		decoded.sort_unstable();
		Ok(Self {
			layout: layout.clone(),
			expressions,
			ids,
			literals,
			absent: absent.to_vec(),
			decoded,
		})
	}

	fn dictionaries<T: Resolve + ?Sized>(&self, txn: &mut T) -> Result<HashMap<usize, Dictionary>, ValueError> {
		let mut dictionaries: HashMap<usize, Dictionary> = HashMap::new();
		for index in self.decoded.iter().chain(self.literals.iter().map(|(p, _)| p)) {
			if !dictionaries.contains_key(index) {
				let dictionary = self.dictionary(txn, *index)?;
				dictionaries.insert(*index, dictionary);
			}
		}
		Ok(dictionaries)
	}

	fn first_free(&self) -> usize {
		self.layout
			.columns()
			.iter()
			.filter_map(|column| match column.slot {
				RowSlot::Overlay(index) => Some(usize::from(index) + 1),
				_ => None,
			})
			.max()
			.unwrap_or(0)
	}

	fn extended_layout(&self, dictionaries: &HashMap<usize, Dictionary>) -> Result<RowLayout, ValueError> {
		let free = self.first_free();
		let mut columns = self.layout.columns().to_vec();
		for (slot, index) in self.ids.iter().enumerate() {
			let original = &self.layout.columns()[*index];
			columns.push(LayoutColumn {
				name: id_name(slot),
				field_type: original.field_type.clone(),
				slot: original.slot,
			});
		}
		for (offset, index) in self.decoded.iter().enumerate() {
			let column = &mut columns[*index];
			let value_type = decoded_type(column)?.spec().value_type.clone();
			column.field_type = FieldType {
				value_type,
				optional: column.field_type.optional,
				bytes_max: None,
				dictionary_id: None,
				sumtype: None,
				none_only: false,
			};
			column.slot = RowSlot::Overlay(RowOverlayIndex::try_from(free + offset)?);
		}
		for (slot, (index, _)) in self.literals.iter().enumerate() {
			columns.push(LayoutColumn {
				name: literal_name(slot),
				field_type: FieldType {
					value_type: ValueType::DictionaryId(decoded_type(
						&self.layout.columns()[*index],
					)?),
					optional: self.absent.get(slot) == Some(&true),
					bytes_max: None,
					dictionary_id: Some(dictionaries[index].id),
					sumtype: None,
					none_only: false,
				},
				slot: RowSlot::Overlay(RowOverlayIndex::try_from(free + self.decoded.len() + slot)?),
			});
		}
		Ok(RowLayout::new(columns))
	}

	fn bind_literals<T: Find + ?Sized>(
		&self,
		txn: &mut T,
		dictionaries: &HashMap<usize, Dictionary>,
	) -> Result<BoundLiterals, ValueError> {
		let mut ids: Vec<Option<DictionaryEntryId>> = vec![None; self.literals.len()];
		let mut by_dictionary: HashMap<DictionaryId, Vec<usize>> = HashMap::new();
		for (slot, (index, _)) in self.literals.iter().enumerate() {
			by_dictionary.entry(dictionaries[index].id).or_default().push(slot);
		}
		for slots in by_dictionary.values() {
			let dictionary = &dictionaries[&self.literals[slots[0]].0];
			let values: Vec<Value> = slots.iter().map(|slot| self.literals[*slot].1.clone()).collect();
			for (slot, found) in slots.iter().zip(txn.find(dictionary, &values)?) {
				ids[*slot] = found;
			}
		}
		let absent = ids.iter().map(Option::is_none).collect();
		Ok(BoundLiterals {
			ids,
			absent,
		})
	}

	fn rows<T: Resolve + ?Sized>(
		&self,
		txn: &mut T,
		dictionaries: &HashMap<usize, Dictionary>,
		literals: &BoundLiterals,
		rows: &[Row],
	) -> Result<Vec<Row>, ValueError> {
		if self.literals.is_empty() && self.decoded.is_empty() {
			return Ok(rows.to_vec());
		}
		let free = self.first_free();
		let literal_types = self
			.literals
			.iter()
			.map(|(index, _)| decoded_type(&self.layout.columns()[*index]))
			.collect::<Result<Vec<_>, ValueError>>()?;
		let mut decoded: Vec<Vec<Value>> = Vec::with_capacity(self.decoded.len());
		for index in &self.decoded {
			let slot = self.layout.columns()[*index].slot;
			let ids: Vec<Value> = rows.iter().map(|row| row.value(slot)).collect();
			decoded.push(decode_ids(txn, &dictionaries[index], &ids)?);
		}
		Ok(rows.iter()
			.enumerate()
			.map(|(at, row)| {
				let (bases, mut overlay) = row.clone().into_parts();
				overlay.resize(free, Value::none());
				overlay.extend(decoded.iter().map(|values| values[at].clone()));
				overlay.extend(literals.ids.iter().zip(&literal_types).map(|(id, decoded)| match id {
					Some(id) => Value::DictionaryId(*id, decoded.clone()),
					None => Value::none_of(ValueType::DictionaryId(decoded.clone())),
				}));
				Row::new(bases, overlay)
			})
			.collect())
	}

	fn dictionary<T: Resolve + ?Sized>(&self, txn: &mut T, index: usize) -> Result<Dictionary, ValueError> {
		let column = &self.layout.columns()[index];
		let id = dictionary_column(&column.field_type)
			.expect("a bound dictionary column carries its dictionary");
		txn.dictionary(id)?.ok_or_else(|| {
			ValueError::from(FlowSinkError::DictionaryNotFound {
				dictionary_id: format!("{:?}", id),
				column: column.name.clone(),
			})
		})
	}
}
