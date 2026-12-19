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
fn test_text() {
	let bump = Bump::new();
	let source = "'ElodiE'";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Text(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "ElodiE");
}

#[test]
fn test_number_42() {
	let bump = Bump::new();
	let source = "42";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Number(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "42");
}

#[test]
fn test_true() {
	let bump = Bump::new();
	let source = "true";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Bool(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert!(node.value());
}

#[test]
fn test_false() {
	let bump = Bump::new();
	let source = "false";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Bool(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert!(!node.value());
}

#[test]
fn test_date() {
	let bump = Bump::new();
	let source = "@2024-03-15";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15");
}

#[test]
fn test_time() {
	let bump = Bump::new();
	let source = "@14:30:00";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "14:30:00");
}

#[test]
fn test_time_milliseconds() {
	let bump = Bump::new();
	let source = "@14:30:00.123";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "14:30:00.123");
}

#[test]
fn test_time_microseconds() {
	let bump = Bump::new();
	let source = "@14:30:00.123456";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "14:30:00.123456");
}

#[test]
fn test_time_nanoseconds() {
	let bump = Bump::new();
	let source = "@14:30:00.123456789";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "14:30:00.123456789");
}

#[test]
fn test_time_with_timezone() {
	let bump = Bump::new();
	let source = "@14:30:00Z";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "14:30:00Z");
}

#[test]
fn test_time_milliseconds_with_timezone() {
	let bump = Bump::new();
	let source = "@14:30:00.123Z";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "14:30:00.123Z");
}

#[test]
fn test_time_microseconds_with_timezone() {
	let bump = Bump::new();
	let source = "@14:30:00.123456Z";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "14:30:00.123456Z");
}

#[test]
fn test_time_nanoseconds_with_timezone() {
	let bump = Bump::new();
	let source = "@14:30:00.123456789Z";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "14:30:00.123456789Z");
}

#[test]
fn test_time_with_offset_timezone() {
	let bump = Bump::new();
	let source = "@14:30:00+05:30";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "14:30:00+05:30");
}

#[test]
fn test_datetime() {
	let bump = Bump::new();
	let source = "@2024-03-15T14:30:00Z";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15T14:30:00Z");
}

#[test]
fn test_datetime_milliseconds() {
	let bump = Bump::new();
	let source = "@2024-03-15T14:30:00.123Z";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15T14:30:00.123Z");
}

#[test]
fn test_datetime_microseconds() {
	let bump = Bump::new();
	let source = "@2024-03-15T14:30:00.123456Z";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15T14:30:00.123456Z");
}

#[test]
fn test_datetime_nanoseconds() {
	let bump = Bump::new();
	let source = "@2024-03-15T14:30:00.123456789Z";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15T14:30:00.123456789Z");
}

#[test]
fn test_datetime_without_timezone() {
	let bump = Bump::new();
	let source = "@2024-03-15T14:30:00";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15T14:30:00");
}

#[test]
fn test_datetime_milliseconds_without_timezone() {
	let bump = Bump::new();
	let source = "@2024-03-15T14:30:00.123";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15T14:30:00.123");
}

#[test]
fn test_datetime_microseconds_without_timezone() {
	let bump = Bump::new();
	let source = "@2024-03-15T14:30:00.123456";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15T14:30:00.123456");
}

#[test]
fn test_datetime_nanoseconds_without_timezone() {
	let bump = Bump::new();
	let source = "@2024-03-15T14:30:00.123456789";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15T14:30:00.123456789");
}

#[test]
fn test_range_interval_date() {
	let bump = Bump::new();
	let source = "@2024-03-15..2024-03-16";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15..2024-03-16");
}

#[test]
fn test_range_interval_time() {
	let bump = Bump::new();
	let source = "@14:30:00..15:30:00";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "14:30:00..15:30:00");
}

#[test]
fn test_range_interval_datetime() {
	let bump = Bump::new();
	let source = "@2024-03-15T14:30:00..2024-03-15T15:30:00";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15T14:30:00..2024-03-15T15:30:00");
}

#[test]
fn test_mixed_range_interval() {
	let bump = Bump::new();
	let source = "@2024-03-15..14:30:00";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "2024-03-15..14:30:00");
}

#[test]
fn test_duration_interval_date() {
	let bump = Bump::new();
	let source = "@P1D";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "P1D");
}

#[test]
fn test_duration_interval_time() {
	let bump = Bump::new();
	let source = "@PT2H30M";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "PT2H30M");
}

#[test]
fn test_duration_interval_datetime() {
	let bump = Bump::new();
	let source = "@P1Y2M3DT4H5M6S";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Temporal(node))) = result[0].nodes.first() else {
		panic!()
	};
	assert_eq!(node.value(), "P1Y2M3DT4H5M6S");
}
