// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, create::AstCreate},
		parse::parse,
	},
	bump::BumpBox,
	token::tokenize,
};

#[test]
fn identifier() {
	let bump = Bump::new();
	let source = "x";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Identifier(identifier) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};
	assert_eq!(identifier.text(), "x");
}

#[test]
fn identifier_with_underscore() {
	let bump = Bump::new();
	let source = "some_identifier";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Identifier(identifier) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};
	assert_eq!(identifier.text(), "some_identifier");
}

#[test]
fn identifier_with_hyphen_context_aware() {
	let bump = Bump::new();
	let source = "CREATE NAMESPACE my-identifier";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = BumpBox::into_inner(create) {
		assert_eq!(ns.namespace.segments[0].text(), "my-identifier");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_with_multiple_hyphens() {
	let bump = Bump::new();
	let source = "CREATE NAMESPACE user-profile-data";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = BumpBox::into_inner(create) {
		assert_eq!(ns.namespace.segments[0].text(), "user-profile-data");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_with_double_hyphens_should_fail() {
	let bump = Bump::new();

	let source = "CREATE NAMESPACE name--space";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens: Vec<_> = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	assert_eq!(tokens.len(), 6);

	let result = parse(&bump, source, tokens);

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
	let bump = Bump::new();
	let source = "`my-identifier`";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Identifier(identifier) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};
	assert_eq!(identifier.text(), "my-identifier");
}

#[test]
fn identifier_backtick_without_hyphen() {
	let bump = Bump::new();
	let source = "`myidentifier`";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Identifier(identifier) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};
	assert_eq!(identifier.text(), "myidentifier");
}

#[test]
fn identifier_backtick_with_underscore() {
	let bump = Bump::new();
	let source = "`my_identifier`";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Identifier(identifier) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};
	assert_eq!(identifier.text(), "my_identifier");
}

#[test]
fn identifier_with_hyphen_and_number_suffix() {
	let bump = Bump::new();

	let source = "CREATE NAMESPACE twap-10min";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = BumpBox::into_inner(create) {
		assert_eq!(ns.namespace.segments[0].text(), "twap-10min");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_with_hyphen_and_number_middle() {
	let bump = Bump::new();

	let source = "CREATE NAMESPACE avg-10min-window";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = BumpBox::into_inner(create) {
		assert_eq!(ns.namespace.segments[0].text(), "avg-10min-window");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_with_keyword_and_number() {
	let bump = Bump::new();
	let source = "CREATE NAMESPACE create-2024-table";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = BumpBox::into_inner(create) {
		assert_eq!(ns.namespace.segments[0].text(), "create-2024-table");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_digit_starting() {
	let bump = Bump::new();
	let source = "CREATE NAMESPACE 10min";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = BumpBox::into_inner(create) {
		assert_eq!(ns.namespace.segments[0].text(), "10min");
	} else {
		panic!("Expected namespace creation");
	}
}

#[test]
fn identifier_digit_starting_with_hyphen() {
	let bump = Bump::new();
	let source = "CREATE NAMESPACE 10min-window";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Create(create) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!()
	};

	if let AstCreate::Namespace(ns) = BumpBox::into_inner(create) {
		assert_eq!(ns.namespace.segments[0].text(), "10min-window");
	} else {
		panic!("Expected namespace creation");
	}
}
