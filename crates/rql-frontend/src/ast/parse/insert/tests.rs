// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, AstStatement, query::AstFrom},
		parse::Parser,
	},
	token::tokenize,
};

#[test]
fn test_insert_with_inline_array() {
	let bump = Bump::new();
	let source = r#"
        INSERT users [{ id: 1, name: "Alice" }]
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Insert(insert)) = result.nodes.first() else {
		panic!("not insert")
	};

	assert!(insert.target.namespace.is_empty());
	assert_eq!(insert.target.name.text(), "users");

	assert!(matches!(*insert.source, Ast::From(AstFrom::Inline { .. })));
}

#[test]
fn test_insert_with_namespace() {
	let bump = Bump::new();
	let source = r#"
        INSERT test::users [{ id: 1, name: "Bob" }]
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Insert(insert)) = result.nodes.first() else {
		panic!("not insert")
	};

	assert_eq!(insert.target.namespace[0].text(), "test");
	assert_eq!(insert.target.name.text(), "users");
}

#[test]
fn test_insert_from_source_table() {
	let bump = Bump::new();
	let source = r#"
        INSERT target_table FROM source_table
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Insert(insert)) = result.nodes.first() else {
		panic!("not insert")
	};

	assert!(insert.target.namespace.is_empty());
	assert_eq!(insert.target.name.text(), "target_table");

	if let Ast::From(AstFrom::Source {
		source,
		..
	}) = &*insert.source
	{
		assert_eq!(source.name.text(), "source_table");
	} else {
		panic!("Expected FROM with table source");
	}
}

#[test]
fn test_insert_variable() {
	let bump = Bump::new();
	let source = r#"
        INSERT users $data
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Insert(insert)) = result.nodes.first() else {
		panic!("not insert")
	};

	assert!(insert.target.namespace.is_empty());
	assert_eq!(insert.target.name.text(), "users");

	assert!(matches!(*insert.source, Ast::From(AstFrom::Variable { .. })));
}

#[test]
fn test_insert_missing_source_fails() {
	let bump = Bump::new();
	let source = r#"
        INSERT users
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();
	assert!(result.is_err());
}

#[test]
fn test_insert_missing_target_fails() {
	let bump = Bump::new();
	let source = r#"
        INSERT [{ id: 1 }]
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();
	assert!(result.is_err());
}

#[test]
fn test_insert_multiple_rows() {
	let bump = Bump::new();
	let source = r#"
        INSERT users [
          { id: 1, name: "Alice" },
          { id: 2, name: "Bob" },
          { id: 3, name: "Charlie" }
        ]
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Insert(insert)) = result.nodes.first() else {
		panic!("not insert")
	};

	if let Ast::From(AstFrom::Inline {
		list,
		..
	}) = &*insert.source
	{
		assert_eq!(list.len(), 3);
	} else {
		panic!("Expected FROM with inline data");
	}
}

#[test]
fn test_insert_ordinal_single_row() {
	let bump = Bump::new();
	let source = r#"INSERT users [(1, "Alice")]"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Insert(insert)) = result.nodes.first() else {
		panic!("not insert")
	};

	assert!(insert.target.namespace.is_empty());
	assert_eq!(insert.target.name.text(), "users");

	if let Ast::From(AstFrom::Inline {
		list,
		..
	}) = &*insert.source
	{
		assert_eq!(list.len(), 1);
		let Ast::Tuple(tuple) = &list[0] else {
			panic!("not tuple")
		};
		assert_eq!(tuple.len(), 2);
	} else {
		panic!("Expected FROM with inline data");
	}
}

#[test]
fn test_insert_ordinal_multiple_rows() {
	let bump = Bump::new();
	let source = r#"
		INSERT users [
		  (1, "Alice", "alice@example.com", true),
		  (2, "Bob", "bob@example.com", false)
		]
		"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Insert(insert)) = result.nodes.first() else {
		panic!("not insert")
	};

	if let Ast::From(AstFrom::Inline {
		list,
		..
	}) = &*insert.source
	{
		assert_eq!(list.len(), 2);
		let Ast::Tuple(tuple0) = &list[0] else {
			panic!("not tuple")
		};
		assert_eq!(tuple0.len(), 4);
		let Ast::Tuple(tuple1) = &list[1] else {
			panic!("not tuple")
		};
		assert_eq!(tuple1.len(), 4);
	} else {
		panic!("Expected FROM with inline data");
	}
}

#[test]
fn test_insert_ordinal_with_namespace() {
	let bump = Bump::new();
	let source = r#"INSERT test::users [(1, "Alice")]"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Insert(insert)) = result.nodes.first() else {
		panic!("not insert")
	};

	assert_eq!(insert.target.namespace[0].text(), "test");
	assert_eq!(insert.target.name.text(), "users");

	if let Ast::From(AstFrom::Inline {
		list,
		..
	}) = &*insert.source
	{
		assert_eq!(list.len(), 1);
		assert!(matches!(list[0], Ast::Tuple(_)));
	} else {
		panic!("Expected FROM with inline data");
	}
}

fn parse_one_statement<'b>(bump: &'b Bump, source: &'b Arc<str>) -> AstStatement<'b> {
	let tokens = tokenize(bump, source).unwrap().into_iter().collect();
	let mut parser = Parser::new(bump, source, tokens);
	let mut result = parser.parse().unwrap();
	result.pop().unwrap()
}

fn parse_insert_error(source: &str) -> String {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	format!("{:?}", parser.parse().unwrap_err())
}

#[test]
fn test_insert_with_parses_both_options() {
	let bump = Bump::new();
	let shared_source: Arc<str> =
		Arc::from(r#"INSERT test::jobs [{ id: 1 }] WITH { deduplication_key: "k", not_before: n }"#);
	let statement = parse_one_statement(&bump, &shared_source);
	let Some(Ast::Insert(insert)) = statement.nodes.first() else {
		panic!("not insert")
	};

	let with_options = insert.with_options.as_ref().expect("WITH must be parsed");
	assert!(with_options.deduplication_key.is_some());
	assert!(with_options.not_before.is_some());
}

#[test]
fn test_insert_with_parses_a_single_option() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from(r#"INSERT test::jobs [{ id: 1 }] WITH { deduplication_key: "k" }"#);
	let statement = parse_one_statement(&bump, &shared_source);
	let Some(Ast::Insert(insert)) = statement.nodes.first() else {
		panic!("not insert")
	};

	let with_options = insert.with_options.as_ref().expect("WITH must be parsed");
	assert!(with_options.deduplication_key.is_some());
	assert!(with_options.not_before.is_none(), "an absent option must stay absent");
}

#[test]
fn test_insert_without_with_has_no_options() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("INSERT test::jobs [{ id: 1 }]");
	let statement = parse_one_statement(&bump, &shared_source);
	let Some(Ast::Insert(insert)) = statement.nodes.first() else {
		panic!("not insert")
	};

	assert!(insert.with_options.is_none());
}

#[test]
fn test_insert_with_precedes_returning() {
	let bump = Bump::new();
	let shared_source: Arc<str> =
		Arc::from(r#"INSERT test::jobs [{ id: 1 }] WITH { deduplication_key: "k" } RETURNING { id }"#);
	let statement = parse_one_statement(&bump, &shared_source);
	let Some(Ast::Insert(insert)) = statement.nodes.first() else {
		panic!("not insert")
	};

	assert!(insert.with_options.is_some(), "WITH must survive a following RETURNING");
	assert!(insert.returning.is_some(), "RETURNING must survive a preceding WITH");
}

#[test]
fn test_insert_with_rejects_an_unknown_option() {
	let error = parse_insert_error(r#"INSERT test::jobs [{ id: 1 }] WITH { nope: 1 }"#);
	assert!(error.contains("nope"), "the error must name the offending option, got: {error}");
}

#[test]
fn test_insert_with_rejects_a_repeated_option() {
	let error = parse_insert_error(r#"INSERT test::jobs [{ id: 1 }] WITH { not_before: a, not_before: b }"#);
	assert!(error.contains("not_before"), "the error must name the repeated option, got: {error}");
}
