// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::JoinType,
	error::diagnostic::operation::lookup_right_unsupported,
	operator_with::{JoinWith, LookupWith},
};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::physical::{JoinInnerNode, JoinLeftNode, JoinNaturalNode, LookupNode, PhysicalPlan};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::{
	logical::{
		query::join::{inner_join_ast, left_join_ast, natural_join_ast},
		tree::QueryTree,
	},
	physical::{
		Compiler,
		remote::{PushDown, try_remote_join},
	},
};

impl Compiler {
	#[inline(never)]
	pub(crate) fn compile_join_inner(
		&mut self,
		rx: &mut Transaction<'_>,
		on: Vec<Expression>,
		alias: Option<Fragment>,
		with: JoinWith,
		input: Box<QueryTree>,
		right: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let left = self.compile_tree(rx, *input)?;
		let right = self.compile_tree(rx, *right)?;

		let (left, right) = match try_remote_join(left, right, |query| {
			inner_join_ast(&on, &alias, &with, query, &self.lifted)
		})? {
			PushDown::Pushed(pushed) => return Ok(pushed),
			PushDown::Local(pair) => pair,
		};

		let alias = alias.map(|a| a.to_owned());
		return Ok(PhysicalPlan::JoinInner(JoinInnerNode {
			left: Box::new(left),
			right: Box::new(right),
			on,
			alias,
			with,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_join_left(
		&mut self,
		rx: &mut Transaction<'_>,
		on: Vec<Expression>,
		alias: Option<Fragment>,
		with: JoinWith,
		input: Box<QueryTree>,
		right: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let left = self.compile_tree(rx, *input)?;
		let right = self.compile_tree(rx, *right)?;

		let (left, right) = match try_remote_join(left, right, |query| {
			left_join_ast(&on, &alias, &with, query, &self.lifted)
		})? {
			PushDown::Pushed(pushed) => return Ok(pushed),
			PushDown::Local(pair) => pair,
		};

		let alias = alias.map(|a| a.to_owned());
		return Ok(PhysicalPlan::JoinLeft(JoinLeftNode {
			left: Box::new(left),
			right: Box::new(right),
			on,
			alias,
			with,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_join_natural(
		&mut self,
		rx: &mut Transaction<'_>,
		join_type: JoinType,
		fragment: Fragment,
		alias: Option<Fragment>,
		with: JoinWith,
		input: Box<QueryTree>,
		right: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let left = self.compile_tree(rx, *input)?;
		let right = self.compile_tree(rx, *right)?;

		let (left, right) = match try_remote_join(left, right, |query| {
			natural_join_ast(join_type, &alias, &with, query, &self.lifted)
		})? {
			PushDown::Pushed(pushed) => return Ok(pushed),
			PushDown::Local(pair) => pair,
		};

		let alias = alias.map(|a| a.to_owned());
		return Ok(PhysicalPlan::JoinNatural(JoinNaturalNode {
			left: Box::new(left),
			right: Box::new(right),
			join_type,
			fragment: fragment.to_owned(),
			alias,
			with,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_lookup(
		&mut self,
		rx: &mut Transaction<'_>,
		join_type: JoinType,
		on: Vec<Expression>,
		alias: Fragment,
		with: LookupWith,
		input: Box<QueryTree>,
		right: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let alias = alias.to_owned();
		let left = self.compile_tree(rx, *input)?;
		let right = self.compile_tree(rx, *right)?;
		if let PhysicalPlan::RemoteScan(remote) = &right {
			return_error!(lookup_right_unsupported(alias, &remote.remote_name));
		}

		return Ok(PhysicalPlan::Lookup(LookupNode {
			left: Box::new(left),
			right: Box::new(right),
			on,
			alias,
			join_type,
			with,
		}));
	}
}
