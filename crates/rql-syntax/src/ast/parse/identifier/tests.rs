// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::{
	ast::{
		ast::{Ast, create::AstCreate},
		parse::parse,
	},
	token::tokenize,
};

#[test]
fn identifier() {
	let source = "x";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Identifier(identifier) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};
	assert_eq!(identifier.text(), "x");
}

#[test]
fn identifier_with_underscore() {
	let source = "some_identifier";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Identifier(identifier) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};
	assert_eq!(identifier.text(), "some_identifier");
}

#[test]
fn identifier_with_hyphen_context_aware() {
	let source = "CREATE NAMESPACE my-identifier";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = *create {
		assert_eq!(ns.namespace.segments[0].text(), "my-identifier");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_with_multiple_hyphens() {
	let source = "CREATE NAMESPACE user-profile-data";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = *create {
		assert_eq!(ns.namespace.segments[0].text(), "user-profile-data");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_with_double_hyphens_should_fail() {
	let source = "CREATE NAMESPACE name--space";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 6);

	let result = parse(tokens);

	assert!(result.is_err(), "Parser should reject trailing tokens after CREATE statement");

	if let Err(e) = result {
		let error_msg = format!("{:?}", e);
		assert!(
			error_msg.contains("unexpected") || error_msg.contains("DDL"),
			"Error should mention unexpected tokens or DDL: {}",
			error_msg
		);
	}
}

#[test]
fn identifier_backtick_with_hyphen() {
	let source = "`my-identifier`";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Identifier(identifier) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};
	assert_eq!(identifier.text(), "my-identifier");
}

#[test]
fn identifier_backtick_without_hyphen() {
	let source = "`myidentifier`";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Identifier(identifier) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};
	assert_eq!(identifier.text(), "myidentifier");
}

#[test]
fn identifier_backtick_with_underscore() {
	let source = "`my_identifier`";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Identifier(identifier) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};
	assert_eq!(identifier.text(), "my_identifier");
}

#[test]
fn identifier_with_hyphen_and_number_suffix() {
	let source = "CREATE NAMESPACE twap-10min";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = *create {
		assert_eq!(ns.namespace.segments[0].text(), "twap-10min");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_with_hyphen_and_number_middle() {
	let source = "CREATE NAMESPACE avg-10min-window";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = *create {
		assert_eq!(ns.namespace.segments[0].text(), "avg-10min-window");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_with_keyword_and_number() {
	let source = "CREATE NAMESPACE create-2024-table";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = *create {
		assert_eq!(ns.namespace.segments[0].text(), "create-2024-table");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_digit_starting() {
	let source = "CREATE NAMESPACE 10min";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = *create {
		assert_eq!(ns.namespace.segments[0].text(), "10min");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_digit_starting_with_hyphen() {
	let source = "CREATE NAMESPACE 10min-window";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = *create {
		assert_eq!(ns.namespace.segments[0].text(), "10min-window");
	} else {
		panic!("Expected namespace creation");
	}
}
