// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod cache;
pub mod enforce;
pub mod error;
pub mod evaluate;
pub mod visible;

mod read;
mod walk;

use std::sync::Arc;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::catalog::policy::{Policy, PolicyOperation, PolicyTargetType};
use reifydb_rql_plan::{
	compile::RqlCompiler,
	logical::{LogicalPlan, PlanTarget},
};
use reifydb_rql_syntax::ast::{ast::Ast, parse};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::walk::{Walk, inject_plans};

#[instrument(name = "policy::inject", level = "trace", skip_all)]
pub fn inject_from_policies(
	plans: Vec<LogicalPlan>,
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
) -> Result<Vec<LogicalPlan>, ValueError> {
	let walk = match tx.identity().is_privileged() {
		true => Walk::Privileged,
		false => Walk::Caller,
	};
	inject_plans(plans, compiler, catalog, tx, walk)
}

pub(crate) fn scope_matches(policy: &Policy, target_ns: &str, target_obj: &str) -> bool {
	match (&policy.target_namespace, &policy.target_object) {
		(None, None) => true,
		(Some(ns), None) => {
			target_ns == ns
				|| target_ns.strip_prefix(ns.as_str()).is_some_and(|rest| rest.starts_with("::"))
		}
		(Some(ns), Some(obj)) => ns == target_ns && obj == target_obj,
		(None, Some(_)) => false,
	}
}

pub fn reject_body_scan(
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	operation: &str,
	body_source: &str,
) -> Result<(), ValueError> {
	let source: Arc<str> = Arc::from(body_source);
	let walk = Walk::Body {
		operation,
	};
	for mut stmt in parse(&source)? {
		stmt.nodes = stmt.nodes.into_iter().map(unwrap_require).collect();
		let plans = compiler.compile_logical(tx, stmt, PlanTarget::Flow)?;
		inject_plans(plans, compiler, catalog, tx, walk)?;
	}
	Ok(())
}

fn unwrap_require(node: Ast) -> Ast {
	match node {
		Ast::Require(req) => *req.body,
		other => other,
	}
}

pub(crate) fn resolve_policies(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	target_namespace: &str,
	target_object: &str,
	operation: &str,
	target_type: PolicyTargetType,
) -> Result<Vec<(Policy, PolicyOperation)>, ValueError> {
	let policies = catalog.list_all_policies(tx)?;
	let mut result = Vec::new();

	for policy in policies {
		if !policy.enabled {
			continue;
		}
		if policy.target_type != target_type {
			continue;
		}
		if !scope_matches(&policy, target_namespace, target_object) {
			continue;
		}

		let ops = catalog.list_policy_operations(tx, policy.id)?;
		for op in ops {
			if op.operation != operation {
				continue;
			}
			if op.body_source.is_empty() {
				continue;
			}
			result.push((policy.clone(), op));
		}
	}

	Ok(result)
}
