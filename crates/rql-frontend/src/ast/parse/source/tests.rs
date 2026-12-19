// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, create::AstCreate},
		parse::Parser,
	},
	token::tokenize,
};

#[test]
fn test_create_source_basic() {
	let bump = Bump::new();
	let input = r#"CREATE SOURCE shop::order_sync AS {
		FROM postgres {
			uri: "postgres://localhost/mydb",
			query: "SELECT * FROM orders"
		}
		TO shop::orders
	}"#;
	let shared_source: Arc<str> = Arc::from(input);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, input, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;
	let AstCreate::Source(source) = create else {
		panic!("expected Source");
	};

	assert_eq!(source.name.namespace[0].text(), "shop");
	assert_eq!(source.name.name.text(), "order_sync");
	assert_eq!(source.connector.text(), "postgres");
	assert_eq!(source.config.len(), 2);
	assert_eq!(source.config[0].key.text(), "uri");
	assert_eq!(source.config[1].key.text(), "query");
	assert_eq!(source.target.namespace[0].text(), "shop");
	assert_eq!(source.target.name.text(), "orders");
}

#[test]
fn test_create_source_no_namespace() {
	let bump = Bump::new();
	let input = r#"CREATE SOURCE my_source AS {
		FROM kafka {
			uri: "broker:9092",
			topic: "events"
		}
		TO events
	}"#;
	let shared_source: Arc<str> = Arc::from(input);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, input, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;
	let AstCreate::Source(source) = create else {
		panic!("expected Source");
	};

	assert!(source.name.namespace.is_empty());
	assert_eq!(source.name.name.text(), "my_source");
	assert_eq!(source.connector.text(), "kafka");
	assert!(source.target.namespace.is_empty());
	assert_eq!(source.target.name.text(), "events");
}
