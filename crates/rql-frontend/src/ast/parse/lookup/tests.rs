// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::common::JoinType;

use crate::{
	ast::{
		ast::{
			Ast,
			expression::InfixOperator,
			query::{AstFrom, AstLookup, AstOperatorWithValue, JoinConnector},
		},
		parse::Parser,
	},
	bump::Bump,
	token::tokenize,
};

fn only_lookup<'a, 'b>(nodes: &'a [Ast<'b>]) -> &'a AstLookup<'b> {
	match nodes.first() {
		Some(Ast::Lookup(lookup)) => lookup,
		other => panic!("expected a lookup node, got {:?}", other),
	}
}

#[test]
fn test_inner_lookup_with_forget() {
	let bump = Bump::new();
	let source = "inner lookup { from polaris::pool } as info using (pool, info.pool) and (pair, info.pair) with { forget: { left: 10s } }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let lookup = only_lookup(&result[0].nodes);
	assert_eq!(lookup.join_type, JoinType::Inner);
	assert_eq!(lookup.alias.text(), "info");
	assert_eq!(lookup.rql, source);

	let first_node = lookup.subquery.statement.nodes.first().expect("the block must hold a from");
	let Ast::From(AstFrom::Source {
		source,
		..
	}) = first_node
	else {
		panic!("expected a from source in the block, got {:?}", first_node);
	};
	assert_eq!(source.namespace[0].text(), "polaris");
	assert_eq!(source.name.text(), "pool");
	assert_eq!(lookup.subquery.statement.nodes.len(), 1);

	assert_eq!(lookup.using_clause.pairs.len(), 2);
	assert_eq!(lookup.using_clause.pairs[0].connector, Some(JoinConnector::And));
	assert_eq!(lookup.using_clause.pairs[1].connector, None);
	assert_eq!(lookup.using_clause.pairs[0].first.as_identifier().text(), "pool");
	let Ast::Infix(second) = &*lookup.using_clause.pairs[1].second else {
		panic!("not infix")
	};
	assert_eq!(second.left.as_identifier().text(), "info");
	assert!(matches!(second.operator, InfixOperator::AccessTable(_)));
	assert_eq!(second.right.as_identifier().text(), "pair");

	let with = lookup.with.as_ref().expect("the with block must be kept");
	assert_eq!(with.entries.len(), 1);
	assert_eq!(with.entries[0].key.word(), Some("forget"));
	let Some(AstOperatorWithValue::Block(sides)) = &with.entries[0].value else {
		panic!("forget must hold a block, got {:?}", with.entries[0].value);
	};
	assert_eq!(sides.len(), 1);
	assert_eq!(sides[0].key.word(), Some("left"));
}

#[test]
fn test_left_lookup_with_forget() {
	let bump = Bump::new();
	let source = "left lookup { from polaris::price::usd } as base using (info_base_mint, base.mint) with { emit: false, forget: { left: 10s } }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let lookup = only_lookup(&result[0].nodes);
	assert_eq!(lookup.join_type, JoinType::Left);
	assert_eq!(lookup.alias.text(), "base");
	assert_eq!(lookup.using_clause.pairs.len(), 1);
	assert_eq!(lookup.using_clause.pairs[0].first.as_identifier().text(), "info_base_mint");
	assert!(lookup.with.is_some());
}

#[test]
fn test_lookup_after_from_in_pipeline() {
	let bump = Bump::new();
	let source = "from test::orders inner lookup { from test::users } as u using (user_id, u.id) with { emit: false, forget: { left: 1m } }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);
	assert_eq!(result[0].nodes.len(), 2);
	assert!(matches!(result[0].nodes[0], Ast::From(_)));
	let lookup = only_lookup(&result[0].nodes[1..]);
	assert_eq!(lookup.join_type, JoinType::Inner);
	assert_eq!(lookup.alias.text(), "u");
}

#[test]
fn test_inner_join_still_parses_as_join() {
	let bump = Bump::new();
	let source = "inner join { from test::users } as u using (user_id, u.id)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();
	assert!(matches!(result[0].nodes.first(), Some(Ast::Join(_))));
}

#[test]
fn test_lookup_without_alias_fails() {
	let bump = Bump::new();
	let source = "inner lookup { from test::users } using (user_id, u.id) with { emit: false }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	assert!(parser.parse().is_err());
}

#[test]
fn test_lookup_without_using_fails() {
	let bump = Bump::new();
	let source = "inner lookup { from test::users } as u with { emit: false }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	assert!(parser.parse().is_err());
}
