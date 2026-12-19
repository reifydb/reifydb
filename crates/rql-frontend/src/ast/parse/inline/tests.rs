// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, query::AstLiteral},
		parse::parse,
	},
	token::tokenize,
};

#[test]
fn test_empty_inline() {
	let bump = Bump::new();
	let source = "{}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Inline(inline)) = result[0].nodes.first() else {
		panic!("not inline")
	};
	assert_eq!(inline.len(), 0);
}

#[test]
fn test_single_keyed_value() {
	let bump = Bump::new();
	let source = "{id: 1}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Inline(inline)) = result[0].nodes.first() else {
		panic!("not inline")
	};
	assert_eq!(inline.len(), 1);

	let keyed_value = &inline[0];
	assert_eq!(keyed_value.key.text(), "id");
	let Ast::Literal(AstLiteral::Number(value)) = keyed_value.value.as_ref() else {
		panic!()
	};
	assert_eq!(value.value(), "1");
}

#[test]
fn test_keyword() {
	let bump = Bump::new();
	let source = "{value: 1}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Inline(inline)) = result[0].nodes.first() else {
		panic!("not inline")
	};
	assert_eq!(inline.len(), 1);

	let keyed_value = &inline[0];
	assert_eq!(keyed_value.key.text(), "value");
	let Ast::Literal(AstLiteral::Number(value)) = keyed_value.value.as_ref() else {
		panic!()
	};
	assert_eq!(value.value(), "1");
}

#[test]
fn test_text() {
	let bump = Bump::new();
	let source = r#"{text: 'Ada'}"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Inline(inline)) = result[0].nodes.first() else {
		panic!("not inline")
	};
	assert_eq!(inline.len(), 1);

	let keyed_value = &inline[0];
	assert_eq!(keyed_value.key.text(), "text");
	let Ast::Literal(AstLiteral::Text(value)) = keyed_value.value.as_ref() else {
		panic!()
	};
	assert_eq!(value.value(), "Ada");
}

#[test]
fn test_multiple_keyed_values() {
	let bump = Bump::new();
	let source = r#"{id: 1, name: 'Ada'}"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Inline(inline)) = result[0].nodes.first() else {
		panic!("not inline")
	};
	assert_eq!(inline.len(), 2);

	let id_keyed_value = &inline[0];
	assert_eq!(id_keyed_value.key.text(), "id");
	let Ast::Literal(AstLiteral::Number(value)) = id_keyed_value.value.as_ref() else {
		panic!()
	};
	assert_eq!(value.value(), "1");

	let name_keyed_value = &inline[1];
	assert_eq!(name_keyed_value.key.text(), "name");
	let Ast::Literal(AstLiteral::Text(value)) = name_keyed_value.value.as_ref() else {
		panic!()
	};
	assert_eq!(value.value(), "Ada");
}

#[test]
fn test_identifier_value() {
	let bump = Bump::new();
	let source = "{keyed_value: someVariable}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Inline(inline)) = result[0].nodes.first() else {
		panic!("not inline")
	};
	assert_eq!(inline.len(), 1);

	let keyed_value = &inline[0];
	assert_eq!(keyed_value.key.text(), "keyed_value");
	let Ast::Identifier(identifier) = keyed_value.value.as_ref() else {
		panic!()
	};
	assert_eq!(identifier.text(), "someVariable");
}

#[test]
fn test_multiline_inline() {
	let bump = Bump::new();
	let source = r#"{
            id: 42,
            name: 'Database',
            active: true
        }"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Inline(inline)) = result[0].nodes.first() else {
		panic!("not inline")
	};
	assert_eq!(inline.len(), 3);

	let id_keyed_value = &inline[0];
	assert_eq!(id_keyed_value.key.text(), "id");
	let Ast::Literal(AstLiteral::Number(value)) = id_keyed_value.value.as_ref() else {
		panic!()
	};
	assert_eq!(value.value(), "42");

	let name_keyed_value = &inline[1];
	assert_eq!(name_keyed_value.key.text(), "name");
	let Ast::Literal(AstLiteral::Text(value)) = name_keyed_value.value.as_ref() else {
		panic!()
	};
	assert_eq!(value.value(), "Database");

	let active_keyed_value = &inline[2];
	assert_eq!(active_keyed_value.key.text(), "active");
	assert!(matches!(*active_keyed_value.value, Ast::Literal(AstLiteral::Bool(_))));
}

#[test]
fn test_trailing_comma() {
	let bump = Bump::new();
	let source = "{id: 1, name: 'Test'}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Inline(inline)) = result[0].nodes.first() else {
		panic!("not inline")
	};
	assert_eq!(inline.len(), 2);

	let id_keyed_value = &inline[0];
	assert_eq!(id_keyed_value.key.text(), "id");

	let name_keyed_value = &inline[1];
	assert_eq!(name_keyed_value.key.text(), "name");
}

#[test]
fn test_comptokenize_values() {
	let bump = Bump::new();
	let source = "{result: (1 + 2), enabled: !false}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Inline(inline)) = result[0].nodes.first() else {
		panic!("not inline")
	};
	assert_eq!(inline.len(), 2);

	let result_keyed_value = &inline[0];
	assert_eq!(result_keyed_value.key.text(), "result");
	assert!(matches!(*result_keyed_value.value, Ast::Tuple(_)));

	let enabled_keyed_value = &inline[1];
	assert_eq!(enabled_keyed_value.key.text(), "enabled");
	assert!(matches!(*enabled_keyed_value.value, Ast::Prefix(_)));
}

#[test]
fn test_nested_inline() {
	let bump = Bump::new();
	let source = "{user: {id: 1, name: 'John'}}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Inline(inline)) = result[0].nodes.first() else {
		panic!("not inline")
	};
	assert_eq!(inline.len(), 1);

	let user_keyed_value = &inline[0];
	assert_eq!(user_keyed_value.key.text(), "user");
	let Ast::Inline(nested_inline) = &*user_keyed_value.value else {
		panic!("not inline")
	};
	assert_eq!(nested_inline.len(), 2);
	assert_eq!(nested_inline[0].key.text(), "id");
	assert_eq!(nested_inline[1].key.text(), "name");
}
