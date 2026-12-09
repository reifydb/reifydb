// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, slice, sync::Arc};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	expression::{
		AliasExpression, Expression,
		binary::{AndExpression, EqExpression, InExpression, NotEqExpression, OrExpression, XorExpression},
		compound::{ListExpression, PrefixExpression, PrefixOperator, TupleExpression},
		constant::ConstantExpression,
		reference::ColumnExpression,
	},
	interface::{
		catalog::dictionary::Dictionary,
		identifier::{ColumnIdentifier, ColumnObject},
	},
};
use reifydb_evaluate::{expression::context::EvalContext, tree::row::RowExpr};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		system_columns::resolve_column,
		value_type::{
			ValueType,
			field::{FieldType, to_field},
		},
	},
};

use crate::{
	error::FlowSinkError,
	operator::source::{decode_ids, dictionary_column},
	txn::{Find, Resolve},
};

pub(crate) struct DictionaryBinding {
	layout: RowLayout,
	expressions: Vec<Expression>,
	ids: Vec<usize>,
	literals: Vec<(usize, Value)>,
	decoded: Vec<usize>,
}

struct Bound {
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
		if !self.bound.as_ref().is_some_and(|bound| bound.binding.layout == *layout) {
			let binding = DictionaryBinding::new(layout, &self.expressions, self.passing)?;
			let dictionaries = binding.dictionaries(txn)?;
			let extended = binding.extended_layout(&dictionaries)?;
			let exprs = binding
				.expressions
				.iter()
				.map(|expression| RowExpr::bind(expression, &extended, ctx))
				.collect::<Result<Vec<_>, ValueError>>()?;
			self.bound = Some(Bound {
				binding,
				dictionaries,
				exprs,
			});
			*literals = None;
		}
		let bound = self.bound.as_ref().expect("the binding was set above");
		if literals.is_none() {
			*literals = Some(bound.binding.bind_literals(txn, &bound.dictionaries)?);
		}
		Ok(())
	}

	pub(crate) fn exprs(&self) -> &[RowExpr] {
		self.bound.as_ref().map(|bound| bound.exprs.as_slice()).unwrap_or_default()
	}

	pub(crate) fn rows<T: Resolve + ?Sized>(
		&self,
		txn: &mut T,
		literals: &BoundLiterals,
		rows: &[Row],
	) -> Result<Vec<Row>, ValueError> {
		let bound = self.bound.as_ref().expect("rows are extended after bind");
		bound.binding.rows(txn, &bound.dictionaries, literals, rows)
	}
}

pub(crate) struct BoundLiterals {
	ids: Vec<DictionaryEntryId>,
}

impl DictionaryBinding {
	pub(crate) fn new(layout: &RowLayout, expressions: &[Expression], passing: bool) -> Result<Self, ValueError> {
		let mut dictionary_columns = HashMap::new();
		for (index, column) in layout.columns().iter().enumerate() {
			if let Some(dictionary) = dictionary_column(&column.field_type) {
				dictionary_columns.insert(index, dictionary);
			}
		}
		let columns = RecordBatch::new_empty(Arc::new(Schema::new(
			layout.columns()
				.iter()
				.map(|column| to_field(&column.name, &column.field_type))
				.collect::<Vec<_>>(),
		)));
		let mut binder = Binder {
			columns: &columns,
			dictionary_columns: &dictionary_columns,
			ids: Vec::new(),
			literals: Vec::new(),
		};
		let expressions: Vec<Expression> =
			expressions.iter().map(|expression| binder.top(expression, passing)).collect();
		let (ids, literals) = (binder.ids, binder.literals);
		let mut decoded: Vec<usize> = dictionary_columns
			.keys()
			.copied()
			.filter(|index| {
				let name = &layout.columns()[*index].name;
				expressions.iter().any(|expression| mentions(expression, name))
			})
			.collect();
		decoded.sort_unstable();
		Ok(Self {
			layout: layout.clone(),
			expressions,
			ids,
			literals,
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
			let value_type = dictionaries[index].value_type.clone();
			column.field_type = FieldType {
				value_type: Some(
					match column.field_type.value_type.as_ref().is_some_and(ValueType::is_option) {
						true => ValueType::Option(Box::new(value_type)),
						false => value_type,
					},
				),
				..FieldType::default()
			};
			column.slot = RowSlot::Overlay(RowOverlayIndex::try_from(free + offset)?);
		}
		for (slot, (index, _)) in self.literals.iter().enumerate() {
			columns.push(LayoutColumn {
				name: literal_name(slot),
				field_type: FieldType {
					value_type: Some(ValueType::DictionaryId),
					dictionary_id: Some(dictionaries[index].id),
					..FieldType::default()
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
		let ids = ids
			.into_iter()
			.zip(&self.literals)
			.map(|(found, (index, _))| match found {
				Some(id) => Ok(id),
				None => DictionaryEntryId::from_u128(0, dictionaries[index].id_type.clone()),
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(BoundLiterals {
			ids,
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
				overlay.extend(literals.ids.iter().map(|id| Value::DictionaryId(*id)));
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

struct Binder<'a> {
	columns: &'a RecordBatch,
	dictionary_columns: &'a HashMap<usize, DictionaryId>,
	ids: Vec<usize>,
	literals: Vec<(usize, Value)>,
}

impl Binder<'_> {
	fn top(&mut self, expression: &Expression, passing: bool) -> Expression {
		if passing {
			if let Some((index, _)) = self.dictionary_column(expression) {
				return self.id(index);
			}
			if let Expression::Alias(alias) = expression
				&& let Some((index, _)) = self.dictionary_column(&alias.expression)
			{
				return Expression::Alias(AliasExpression {
					alias: alias.alias.clone(),
					expression: Box::new(self.id(index)),
					fragment: alias.fragment.clone(),
				});
			}
		}
		self.bind(expression)
	}

	fn bind(&mut self, expression: &Expression) -> Expression {
		match expression {
			Expression::And(e) => Expression::And(AndExpression {
				left: Box::new(self.bind(&e.left)),
				right: Box::new(self.bind(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Or(e) => Expression::Or(OrExpression {
				left: Box::new(self.bind(&e.left)),
				right: Box::new(self.bind(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Xor(e) => Expression::Xor(XorExpression {
				left: Box::new(self.bind(&e.left)),
				right: Box::new(self.bind(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Tuple(e) if e.expressions.len() == 1 => Expression::Tuple(TupleExpression {
				expressions: vec![self.bind(&e.expressions[0])],
				fragment: e.fragment.clone(),
			}),
			Expression::Prefix(e) if matches!(e.operator, PrefixOperator::Not(_)) => {
				Expression::Prefix(PrefixExpression {
					operator: e.operator.clone(),
					expression: Box::new(self.bind(&e.expression)),
					fragment: e.fragment.clone(),
				})
			}
			Expression::Equal(e) => match self.pair(&e.left, &e.right) {
				Some((left, right)) => Expression::Equal(EqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: e.fragment.clone(),
				}),
				None => expression.clone(),
			},
			Expression::NotEqual(e) => match self.pair(&e.left, &e.right) {
				Some((left, right)) => Expression::NotEqual(NotEqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: e.fragment.clone(),
				}),
				None => expression.clone(),
			},
			Expression::In(e) => match self.list(&e.value, &e.list) {
				Some((value, list)) => Expression::In(InExpression {
					value: Box::new(value),
					list: Box::new(list),
					negated: e.negated,
					fragment: e.fragment.clone(),
				}),
				None => expression.clone(),
			},
			_ => expression.clone(),
		}
	}

	fn pair(&mut self, left: &Expression, right: &Expression) -> Option<(Expression, Expression)> {
		match (self.dictionary_column(left), self.dictionary_column(right)) {
			(Some((l, ld)), Some((r, rd))) if ld == rd => Some((self.id(l), self.id(r))),
			(Some((index, _)), None) => {
				let text = text_constant(right)?;
				Some((self.id(index), self.literal(index, text)))
			}
			(None, Some((index, _))) => {
				let text = text_constant(left)?;
				Some((self.literal(index, text), self.id(index)))
			}
			_ => None,
		}
	}

	fn list(&mut self, value: &Expression, list: &Expression) -> Option<(Expression, Expression)> {
		let (index, _) = self.dictionary_column(value)?;
		let items = match list {
			Expression::Tuple(tuple) => &tuple.expressions,
			Expression::List(list) => &list.expressions,
			single => slice::from_ref(single),
		};
		let texts: Vec<Value> = items.iter().map(text_constant).collect::<Option<_>>()?;
		let bound: Vec<Expression> = texts.into_iter().map(|text| self.literal(index, text)).collect();
		let list = match list {
			Expression::Tuple(tuple) => Expression::Tuple(TupleExpression {
				expressions: bound,
				fragment: tuple.fragment.clone(),
			}),
			Expression::List(list) => Expression::List(ListExpression {
				expressions: bound,
				fragment: list.fragment.clone(),
			}),
			_ => bound.into_iter().next().expect("a single list item binds to one literal"),
		};
		Some((self.id(index), list))
	}

	fn dictionary_column(&self, expression: &Expression) -> Option<(usize, DictionaryId)> {
		let Expression::Column(column) = expression else {
			return None;
		};
		let index = resolve_column(self.columns, column.0.name.text())?;
		self.dictionary_columns.get(&index).map(|dictionary| (index, *dictionary))
	}

	fn id(&mut self, index: usize) -> Expression {
		let slot = match self.ids.iter().position(|p| *p == index) {
			Some(slot) => slot,
			None => {
				self.ids.push(index);
				self.ids.len() - 1
			}
		};
		synthetic(id_name(slot))
	}

	fn literal(&mut self, index: usize, text: Value) -> Expression {
		let slot = match self.literals.iter().position(|(p, v)| *p == index && *v == text) {
			Some(slot) => slot,
			None => {
				self.literals.push((index, text));
				self.literals.len() - 1
			}
		};
		synthetic(literal_name(slot))
	}
}

fn text_constant(expression: &Expression) -> Option<Value> {
	match expression {
		Expression::Constant(ConstantExpression::Text {
			fragment,
		}) => Some(Value::Utf8(fragment.text().to_string())),
		_ => None,
	}
}

fn synthetic(name: String) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("")),
		name: Fragment::internal(name),
	}))
}

fn id_name(slot: usize) -> String {
	format!("__dictionary_id_{slot}")
}

fn literal_name(slot: usize) -> String {
	format!("__dictionary_literal_{slot}")
}

fn mentions(expression: &Expression, name: &str) -> bool {
	match expression {
		Expression::Column(column) => column.0.name.text() == name,
		Expression::AccessSource(access) => access.column.name.text() == name,
		Expression::Constant(_)
		| Expression::Parameter(_)
		| Expression::Variable(_)
		| Expression::Type(_)
		| Expression::IsVariant(_) => false,
		Expression::Call(e) => e.args.iter().any(|arg| mentions(arg, name)),
		Expression::Add(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::Sub(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::Mul(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::Div(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::Rem(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::GreaterThan(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::GreaterThanEqual(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::LessThan(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::LessThanEqual(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::Equal(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::NotEqual(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::And(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::Or(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::Xor(e) => mentions(&e.left, name) || mentions(&e.right, name),
		Expression::Between(e) => {
			mentions(&e.value, name) || mentions(&e.lower, name) || mentions(&e.upper, name)
		}
		Expression::In(e) => mentions(&e.value, name) || mentions(&e.list, name),
		Expression::Contains(e) => mentions(&e.value, name) || mentions(&e.list, name),
		Expression::Cast(e) => mentions(&e.expression, name),
		Expression::Prefix(e) => mentions(&e.expression, name),
		Expression::Alias(e) => mentions(&e.expression, name),
		Expression::FieldAccess(e) => mentions(&e.object, name),
		Expression::If(e) => {
			mentions(&e.condition, name)
				|| mentions(&e.then_expr, name)
				|| e.else_ifs.iter().any(|branch| {
					mentions(&branch.condition, name) || mentions(&branch.then_expr, name)
				}) || e.else_expr.as_ref().is_some_and(|branch| mentions(branch, name))
		}
		Expression::Tuple(e) => e.expressions.iter().any(|item| mentions(item, name)),
		Expression::List(e) => e.expressions.iter().any(|item| mentions(item, name)),
		Expression::Map(e) => e.expressions.iter().any(|item| mentions(item, name)),
		Expression::Extend(e) => e.expressions.iter().any(|item| mentions(item, name)),
		Expression::Record(e) => e.fields.iter().any(|(_, item)| mentions(item, name)),
	}
}
