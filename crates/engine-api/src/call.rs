// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::{
	ast::{
		ast::{
			Ast, AstCall,
			expression::{AstTuple, AstVariable},
		},
		identifier::MaybeQualifiedFunctionIdentifier,
	},
	print::printer::print_node,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

pub fn call_rql(qualified: &str, arity: usize) -> Result<String, ValueError> {
	let (namespaces, name) = match qualified.rsplit_once("::") {
		Some((namespace, name)) => (namespace.split("::").map(Fragment::internal).collect(), name),
		None => (Vec::new(), qualified),
	};
	let arguments = (1..=arity)
		.map(|i| {
			Ast::Variable(AstVariable {
				token: Fragment::internal(format!("${i}")),
			})
		})
		.collect();
	let call = Ast::Call(AstCall {
		token: Fragment::internal("call"),
		function: MaybeQualifiedFunctionIdentifier {
			namespaces,
			name: Fragment::internal(name),
		},
		arguments: AstTuple {
			token: Fragment::internal("("),
			nodes: arguments,
		},
	});
	Ok(print_node(&call)?)
}
