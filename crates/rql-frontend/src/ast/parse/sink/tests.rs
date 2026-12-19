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
fn test_create_sink_basic() {
	let bump = Bump::new();
	let input = r#"CREATE SINK shop::order_export AS {
		FROM shop::orders
		TO postgres {
			uri: "postgres://warehouse/db",
			table: "exported_orders"
		}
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
	let AstCreate::Sink(sink) = create else {
		panic!("expected Sink");
	};

	assert_eq!(sink.name.namespace[0].text(), "shop");
	assert_eq!(sink.name.name.text(), "order_export");
	assert_eq!(sink.source.namespace[0].text(), "shop");
	assert_eq!(sink.source.name.text(), "orders");
	assert_eq!(sink.connector.text(), "postgres");
	assert_eq!(sink.config.len(), 2);
	assert_eq!(sink.config[0].key.text(), "uri");
	assert_eq!(sink.config[1].key.text(), "table");
}

#[test]
fn test_create_sink_no_namespace() {
	let bump = Bump::new();
	let input = r#"CREATE SINK my_export AS {
		FROM events
		TO kafka {
			uri: "broker:9092",
			topic: "exported-events"
		}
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
	let AstCreate::Sink(sink) = create else {
		panic!("expected Sink");
	};

	assert!(sink.name.namespace.is_empty());
	assert_eq!(sink.name.name.text(), "my_export");
	assert!(sink.source.namespace.is_empty());
	assert_eq!(sink.source.name.text(), "events");
	assert_eq!(sink.connector.text(), "kafka");
}
