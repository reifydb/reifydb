// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::plan::system_columns::{
	reference::{references, sort_references},
	source::{Source, lookup, resolve},
};
pub(crate) mod reference;
pub(crate) mod source;

use reifydb_model::{error::diagnostic::query::column_not_found, interface::resolved::object::ResolvedObject};
use reifydb_rql_expression::{Expression, name::display_label};
use reifydb_rql_plan::nodes::{ReturningScanNode, ScalarNode};
use reifydb_value::{error::ValueError, fragment::Fragment, value::system_columns::SystemColumn};

use crate::plan::physical::{
	AppendPhysicalNode, AppendPhysicalSource, PhysicalPlan,
	scripting::{AssignValue, LetValue, ReturnValue},
};

const DML_ADDRESS: &[SystemColumn] = &[SystemColumn::RowNumbers, SystemColumn::Partitions];

pub fn named_system_columns(plan: &mut PhysicalPlan) -> Result<Vec<SystemColumn>, ValueError> {
	let named = statement(plan, Scope::new(Mode::Query))?;
	let mut scope = Scope::new(Mode::Query);
	scope.named = named;
	statement(plan, scope)
}

pub fn check_system_columns(plan: &mut PhysicalPlan) -> Result<(), ValueError> {
	statement(plan, Scope::new(Mode::Query)).map(drop)
}

pub fn check_flow_system_columns(plan: &mut PhysicalPlan) -> Result<(), ValueError> {
	statement(plan, Scope::new(Mode::EphemeralSubscription)).map(drop)
}

#[derive(Debug, Clone)]
pub(crate) struct Reference {
	column: SystemColumn,
	fragment: Fragment,
}

impl Reference {
	fn same(&self, other: &Reference) -> bool {
		self.column == other.column && self.fragment == other.fragment
	}
}

#[derive(Debug, Clone)]
struct Unmet {
	reference: Reference,
	note: String,
}

#[derive(Debug, Default)]
pub(crate) struct Found {
	named: Vec<SystemColumn>,
	unmet: Vec<Unmet>,
}

impl Found {
	fn named(named: Vec<SystemColumn>) -> Self {
		Self {
			named,
			unmet: Vec::new(),
		}
	}

	fn without_named(mut self) -> Self {
		self.named.clear();
		self
	}

	fn without_consumed(mut self, consumed: &[SystemColumn]) -> Self {
		self.named.retain(|column| !consumed.contains(column));
		self
	}

	fn merge(mut self, other: Found) -> Self {
		self.named.extend(other.named);
		self.unmet.extend(other.unmet);
		self
	}
}

#[derive(Clone, Copy)]
enum Mode {
	Query,
	EphemeralSubscription,
	View,
}

#[derive(Clone)]
pub(crate) struct Scope {
	references: Vec<Reference>,
	mode: Mode,
	kept: Vec<SystemColumn>,
	named: Vec<SystemColumn>,
}

impl Scope {
	fn new(mode: Mode) -> Self {
		Self {
			references: Vec::new(),
			mode,
			kept: Vec::new(),
			named: Vec::new(),
		}
	}

	fn fresh(&self) -> Self {
		Self {
			named: self.named.clone(),
			..Self::new(self.mode)
		}
	}

	fn in_view(&self) -> Self {
		Self::new(Mode::View)
	}

	fn keeping(mut self, columns: &[SystemColumn]) -> Self {
		self.kept.extend_from_slice(columns);
		self
	}

	fn with(mut self, references: Vec<Reference>) -> Self {
		self.references.extend(references);
		self
	}

	fn supplied_by(mut self, expressions: &[Expression]) -> Self {
		let labels: Vec<Option<SystemColumn>> =
			expressions.iter().map(|expression| system_column(display_label(expression).text())).collect();
		self.references.retain(|reference| !labels.contains(&Some(reference.column)));
		self
	}

	fn columns(&self) -> Vec<SystemColumn> {
		self.references.iter().map(|reference| reference.column).collect()
	}

	fn projection_forward(&self) -> Vec<SystemColumn> {
		let columns = self.columns();
		SystemColumn::ALL
			.into_iter()
			.filter(|column| {
				*column == SystemColumn::RowNumbers
					|| columns.contains(column) || self.kept.contains(column)
			})
			.collect()
	}

	fn forward_without(&self, consumed: &[SystemColumn]) -> Vec<SystemColumn> {
		let columns = self.columns();
		SystemColumn::ALL
			.into_iter()
			.filter(|column| {
				*column == SystemColumn::RowNumbers
					|| ((columns.contains(column)
						|| self.kept.contains(column) || self.named.contains(column))
						&& !consumed.contains(column))
			})
			.collect()
	}
}

fn consumed(expressions: &[Expression]) -> Vec<SystemColumn> {
	references(expressions)
		.into_iter()
		.map(|reference| reference.column)
		.filter(|column| *column != SystemColumn::RowNumbers)
		.collect()
}

fn system_column(name: &str) -> Option<SystemColumn> {
	let bare = name.strip_prefix('#').unwrap_or(name);
	SystemColumn::ALL.into_iter().find(|column| &column.name()[1..] == bare)
}

fn statement(plan: &mut PhysicalPlan, scope: Scope) -> Result<Vec<SystemColumn>, ValueError> {
	let Found {
		named,
		unmet,
	} = visit(plan, scope)?;
	match unmet.into_iter().next() {
		None => Ok(SystemColumn::ALL.into_iter().filter(|column| named.contains(column)).collect()),
		Some(Unmet {
			reference,
			note,
		}) => {
			let mut diagnostic = column_not_found(reference.fragment);
			diagnostic.notes.push(note);
			Err(ValueError(Box::new(diagnostic)))
		}
	}
}

fn statements(plans: &mut [PhysicalPlan], scope: &Scope) -> Result<Found, ValueError> {
	let mut named = Vec::new();
	for plan in plans {
		named.extend(statement(plan, scope.fresh())?);
	}
	Ok(Found::named(named))
}

fn nested(plan: &mut PhysicalPlan, scope: &Scope) -> Result<Found, ValueError> {
	Ok(Found::named(statement(plan, scope.fresh())?))
}

fn visit(plan: &mut PhysicalPlan, scope: Scope) -> Result<Found, ValueError> {
	match plan {
		PhysicalPlan::TableScan(node) => Ok(resolve(Source::Table(&node.source), &scope)),
		PhysicalPlan::IndexScan(node) => Ok(resolve(Source::Table(&node.source), &scope)),
		PhysicalPlan::ViewScan(node) => Ok(resolve(Source::View(&node.source), &scope)),
		PhysicalPlan::RingBufferScan(node) => Ok(resolve(Source::RingBuffer(&node.source), &scope)),
		PhysicalPlan::SeriesScan(node) => Ok(resolve(Source::Series(&node.source), &scope)),
		PhysicalPlan::QueueScan(node) => Ok(resolve(Source::Queue(&node.source), &scope)),
		PhysicalPlan::DictionaryScan(_) => Ok(resolve(Source::Dictionary, &scope)),
		PhysicalPlan::ReturningScan(node) => Ok(returning_source(node, &scope)),
		PhysicalPlan::Returning(node) => {
			Ok(visit(&mut node.post, scope.clone())?.merge(optional(&mut node.pre, scope)?))
		}
		PhysicalPlan::InlineData(node) => Ok(resolve(Source::InlineData(node), &scope)),
		PhysicalPlan::RowPointLookup(node) => Ok(lookup(&node.source, &scope)),
		PhysicalPlan::RowListLookup(node) => Ok(lookup(&node.source, &scope)),
		PhysicalPlan::RowRangeScan(node) => Ok(lookup(&node.source, &scope)),
		PhysicalPlan::RowParameterLookup(node) => Ok(lookup(&node.source, &scope)),
		PhysicalPlan::PartitionParameterScan(node) => visit(&mut node.scan, scope),
		PhysicalPlan::SeriesParameterScan(node) => visit(&mut node.scan, scope),
		PhysicalPlan::CallFunction(_)
		| PhysicalPlan::Variable(_)
		| PhysicalPlan::Scalar(ScalarNode::Variable(_))
		| PhysicalPlan::RemoteScan(_)
		| PhysicalPlan::TableVirtualScan(_)
		| PhysicalPlan::Generator(_)
		| PhysicalPlan::Environment(_) => Ok(Found::named(scope.columns())),
		PhysicalPlan::Filter(node) => visit(&mut node.input, scope.with(references(&node.conditions))),
		PhysicalPlan::Gate(node) => visit(&mut node.input, scope.with(references(&node.conditions))),
		PhysicalPlan::Sort(node) => visit(&mut node.input, scope.with(sort_references(&node.by))),
		PhysicalPlan::Take(node) => visit(&mut node.input, scope),
		PhysicalPlan::Changes(node) => visit(&mut node.input, scope),
		PhysicalPlan::Distinct(node) => {
			let distinct = node
				.columns
				.iter()
				.filter_map(|column| {
					system_column(column.name()).map(|system| Reference {
						column: system,
						fragment: column.identifier().clone(),
					})
				})
				.collect();
			visit(&mut node.input, scope.with(distinct))
		}
		PhysicalPlan::Assert(node) => optional(&mut node.input, scope.with(references(&node.conditions))),
		PhysicalPlan::Map(node) => {
			let scope = scope.supplied_by(&node.map);
			node.forward = scope.projection_forward();
			Ok(optional(&mut node.input, scope.with(references(&node.map)))?.without_named())
		}
		PhysicalPlan::Scalar(ScalarNode::Expression(_)) => Ok(Found::default()),
		PhysicalPlan::Extend(node) => {
			let consumed = consumed(&node.extend);
			let scope = scope.supplied_by(&node.extend).with(references(&node.extend));
			Ok(optional(&mut node.input, scope)?.without_consumed(&consumed))
		}
		PhysicalPlan::Patch(node) => {
			let consumed = consumed(&node.assignments);
			let scope = scope.supplied_by(&node.assignments);
			node.forward = scope.forward_without(&consumed);
			Ok(optional(&mut node.input, scope.with(references(&node.assignments)))?
				.without_consumed(&consumed))
		}
		PhysicalPlan::Apply(node) => optional(&mut node.input, scope.with(references(&node.params))),
		PhysicalPlan::Aggregate(node) => {
			visit(&mut node.input, scope.fresh().with(references(node.by.iter().chain(node.map.iter()))))
		}
		PhysicalPlan::Window(node) => optional(
			&mut node.input,
			scope.fresh()
				.with(references(node.group_by.iter().chain(node.aggregations.iter())))
				.keeping(&[SystemColumn::Time]),
		),
		PhysicalPlan::JoinInner(node) => join(&mut node.left, &mut node.right, &node.on, scope),
		PhysicalPlan::JoinLeft(node) => join(&mut node.left, &mut node.right, &node.on, scope),
		PhysicalPlan::JoinNatural(node) => join(&mut node.left, &mut node.right, &[], scope),
		PhysicalPlan::Lookup(node) => join(&mut node.left, &mut node.right, &node.on, scope),
		PhysicalPlan::Append(AppendPhysicalNode::Query {
			left,
			right,
			..
		}) => Ok(visit(left, scope.clone())?.merge(visit(right, scope)?)),
		PhysicalPlan::Append(AppendPhysicalNode::IntoVariable {
			source: AppendPhysicalSource::Statement(plans),
			..
		}) => statements(plans, &scope),
		PhysicalPlan::InsertTable(node) => {
			let found = visit(&mut node.input, scope.fresh())?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::InsertRingBuffer(node) => {
			let found = visit(&mut node.input, scope.fresh())?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::InsertSeries(node) => {
			let found = visit(&mut node.input, scope.fresh())?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::InsertQueue(node) => {
			let own = references(node.deduplication_key.iter().chain(node.not_before.iter()));
			let found = visit(&mut node.input, scope.fresh().with(own))?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::InsertDictionary(node) => {
			let found = visit(&mut node.input, scope.fresh())?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::Update(node) => {
			let found = visit(&mut node.input, scope.fresh().keeping(DML_ADDRESS))?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::UpdateRingBuffer(node) => {
			let found = visit(&mut node.input, scope.fresh().keeping(DML_ADDRESS))?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::UpdateSeries(node) => {
			let found = visit(&mut node.input, scope.fresh().keeping(DML_ADDRESS))?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::Delete(node) => {
			let found = visit(&mut node.input, scope.fresh().keeping(DML_ADDRESS))?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::DeleteRingBuffer(node) => {
			let found = visit(&mut node.input, scope.fresh().keeping(DML_ADDRESS))?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::DeleteSeries(node) => {
			let found = visit(&mut node.input, scope.fresh().keeping(DML_ADDRESS))?;
			returning(found, &mut node.returning, &scope)
		}
		PhysicalPlan::Declare(node) => match &mut node.value {
			LetValue::Statement(plan) => nested(plan, &scope),
			_ => Ok(Found::default()),
		},
		PhysicalPlan::Assign(node) => match &mut node.value {
			AssignValue::Statement(plan) => nested(plan, &scope),
			_ => Ok(Found::default()),
		},
		PhysicalPlan::Return(node) => match &mut node.value {
			Some(ReturnValue::Statement(plan)) => nested(plan, &scope),
			_ => Ok(Found::default()),
		},
		PhysicalPlan::Conditional(node) => {
			let mut found = statements(&mut node.then_branch, &scope)?;
			for branch in &mut node.else_ifs {
				found = found.merge(statements(&mut branch.then_branch, &scope)?);
			}
			if let Some(branch) = &mut node.else_branch {
				found = found.merge(statements(branch, &scope)?);
			}
			Ok(found)
		}
		PhysicalPlan::Loop(node) => statements(&mut node.body, &scope),
		PhysicalPlan::While(node) => statements(&mut node.body, &scope),
		PhysicalPlan::For(node) => {
			Ok(nested(&mut node.iterable, &scope)?.merge(statements(&mut node.body, &scope)?))
		}
		PhysicalPlan::DefineFunction(node) => statements(&mut node.body, &scope),
		PhysicalPlan::DefineClosure(node) => statements(&mut node.body, &scope),
		PhysicalPlan::CreateDeferredView(node) => {
			statement(&mut node.as_clause, scope.in_view())?;
			Ok(Found::default())
		}
		PhysicalPlan::CreateDeferredWindowedViewGroup(node) => {
			for member in &mut node.members {
				statement(&mut member.as_clause, scope.in_view())?;
			}
			Ok(Found::default())
		}
		PhysicalPlan::CreateDurableSubscription(node) => {
			statement(&mut node.as_clause, scope.in_view())?;
			Ok(Found::default())
		}
		PhysicalPlan::CreateTransactionalView(node) => {
			statement(&mut node.as_clause, scope.in_view())?;
			Ok(Found::default())
		}
		_ => Ok(Found::default()),
	}
}

fn optional(input: &mut Option<Box<PhysicalPlan>>, scope: Scope) -> Result<Found, ValueError> {
	match input {
		Some(input) => visit(input, scope),
		None => Ok(Found::default()),
	}
}

fn join(
	left: &mut PhysicalPlan,
	right: &mut PhysicalPlan,
	on: &[Expression],
	scope: Scope,
) -> Result<Found, ValueError> {
	let on = references(on);
	let is_on = |unmet: &Unmet| on.iter().any(|reference| reference.same(&unmet.reference));
	let right_scope = scope.fresh().with(on.clone()).keeping(&[SystemColumn::Time]);
	let left = visit(left, scope.with(on.clone()).keeping(&[SystemColumn::Time]))?;
	let right = visit(right, right_scope)?;
	let lacked_by_right = |unmet: &Unmet| right.unmet.iter().any(|other| other.reference.same(&unmet.reference));
	let mut unmet: Vec<Unmet> =
		left.unmet.into_iter().filter(|unmet| !is_on(unmet) || lacked_by_right(unmet)).collect();
	unmet.extend(right.unmet.iter().filter(|unmet| !is_on(unmet)).cloned());
	Ok(Found {
		named: left.named.into_iter().chain(right.named).collect(),
		unmet,
	})
}

fn returning(found: Found, returning: &mut Option<Box<PhysicalPlan>>, scope: &Scope) -> Result<Found, ValueError> {
	Ok(found.merge(optional(returning, scope.fresh())?))
}

fn returning_source(node: &ReturningScanNode, scope: &Scope) -> Found {
	match &node.source {
		ResolvedObject::Table(table) => resolve(Source::Table(table), scope),
		ResolvedObject::RingBuffer(ringbuffer) => resolve(Source::RingBuffer(ringbuffer), scope),
		ResolvedObject::Series(series) => resolve(Source::Series(series), scope),
		ResolvedObject::Queue(queue) => resolve(Source::Queue(queue), scope),
		ResolvedObject::Dictionary(_) => resolve(Source::Dictionary, scope),
		_ => Found::named(scope.columns()),
	}
}
