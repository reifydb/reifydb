// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use super::*;
use crate::{ast::parse::Parser, token::tokenize};

#[test]
fn test_drop_table_basic() {
	let bump = Bump::new();
	let source = "DROP TABLE users";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::Table(drop) = result else {
		panic!("expected Table")
	};
	assert!(!drop.if_exists);
	assert_eq!(drop.table.name.text(), "users");
	assert!(drop.table.namespace.is_empty());
	assert!(!drop.cascade);
}

#[test]
fn test_drop_table_if_exists_qualified() {
	let bump = Bump::new();
	let source = "DROP TABLE IF EXISTS analytics::users CASCADE";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::Table(drop) = result else {
		panic!("expected Table")
	};
	assert!(drop.if_exists);
	assert_eq!(drop.table.namespace[0].text(), "analytics");
	assert_eq!(drop.table.name.text(), "users");
	assert!(drop.cascade);
}

#[test]
fn test_drop_view_basic() {
	let bump = Bump::new();
	let source = "DROP VIEW my_view";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::View(drop) = result else {
		panic!("expected View")
	};
	assert!(!drop.if_exists);
	assert_eq!(drop.view.name.text(), "my_view");
	assert!(drop.view.namespace.is_empty());
	assert!(!drop.cascade);
}

#[test]
fn test_drop_view_if_exists_qualified() {
	let bump = Bump::new();
	let source = "DROP VIEW IF EXISTS ns::my_view CASCADE";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::View(drop) = result else {
		panic!("expected View")
	};
	assert!(drop.if_exists);
	assert_eq!(drop.view.namespace[0].text(), "ns");
	assert_eq!(drop.view.name.text(), "my_view");
	assert!(drop.cascade);
}

#[test]
fn test_drop_ringbuffer_basic() {
	let bump = Bump::new();
	let source = "DROP RINGBUFFER my_buffer";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::RingBuffer(drop) = result else {
		panic!("expected RingBuffer")
	};
	assert!(!drop.if_exists);
	assert_eq!(drop.ringbuffer.name.text(), "my_buffer");
	assert!(drop.ringbuffer.namespace.is_empty());
	assert!(!drop.cascade);
}

#[test]
fn test_drop_ringbuffer_if_exists_qualified() {
	let bump = Bump::new();
	let source = "DROP RINGBUFFER IF EXISTS ns::my_buffer";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::RingBuffer(drop) = result else {
		panic!("expected RingBuffer")
	};
	assert!(drop.if_exists);
	assert_eq!(drop.ringbuffer.namespace[0].text(), "ns");
	assert_eq!(drop.ringbuffer.name.text(), "my_buffer");
}

#[test]
fn test_drop_queue_basic() {
	let bump = Bump::new();
	let source = "DROP QUEUE my_queue";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::Queue(drop) = result else {
		panic!("expected Queue")
	};
	assert!(!drop.if_exists);
	assert_eq!(drop.queue.name.text(), "my_queue");
	assert!(drop.queue.namespace.is_empty());
	assert!(!drop.cascade);
}

#[test]
fn test_drop_queue_if_exists_qualified_cascade() {
	let bump = Bump::new();
	let source = "DROP QUEUE IF EXISTS ns::my_queue CASCADE";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::Queue(drop) = result else {
		panic!("expected Queue")
	};
	assert!(drop.if_exists);
	assert_eq!(drop.queue.namespace[0].text(), "ns");
	assert_eq!(drop.queue.name.text(), "my_queue");
	assert!(drop.cascade);
}

#[test]
fn test_drop_namespace_basic() {
	let bump = Bump::new();
	let source = "DROP NAMESPACE analytics";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::Namespace(drop) = result else {
		panic!("expected Namespace")
	};
	assert!(!drop.if_exists);
	assert_eq!(drop.namespace.segments.len(), 1);
	assert_eq!(drop.namespace.segments[0].text(), "analytics");
	assert!(!drop.cascade);
}

#[test]
fn test_drop_namespace_if_exists_cascade() {
	let bump = Bump::new();
	let source = "DROP NAMESPACE IF EXISTS analytics CASCADE";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::Namespace(drop) = result else {
		panic!("expected Namespace")
	};
	assert!(drop.if_exists);
	assert_eq!(drop.namespace.segments[0].text(), "analytics");
	assert!(drop.cascade);
}

#[test]
fn test_drop_dictionary_basic() {
	let bump = Bump::new();
	let source = "DROP DICTIONARY my_dict";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::Dictionary(drop) = result else {
		panic!("expected Dictionary")
	};
	assert!(!drop.if_exists);
	assert_eq!(drop.dictionary.name.text(), "my_dict");
	assert!(drop.dictionary.namespace.is_empty());
	assert!(!drop.cascade);
}

#[test]
fn test_drop_dictionary_if_exists_qualified() {
	let bump = Bump::new();
	let source = "DROP DICTIONARY IF EXISTS ns::my_dict CASCADE";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::Dictionary(drop) = result else {
		panic!("expected Dictionary")
	};
	assert!(drop.if_exists);
	assert_eq!(drop.dictionary.namespace[0].text(), "ns");
	assert_eq!(drop.dictionary.name.text(), "my_dict");
	assert!(drop.cascade);
}

#[test]
fn test_drop_enum_basic() {
	let bump = Bump::new();
	let source = "DROP ENUM my_enum";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::Enum(drop) = result else {
		panic!("expected Enum")
	};
	assert!(!drop.if_exists);
	assert_eq!(drop.sumtype.name.text(), "my_enum");
	assert!(drop.sumtype.namespace.is_empty());
	assert!(!drop.cascade);
}

#[test]
fn test_drop_enum_if_exists_qualified() {
	let bump = Bump::new();
	let source = "DROP ENUM IF EXISTS ns::my_enum CASCADE";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::Enum(drop) = result else {
		panic!("expected Enum")
	};
	assert!(drop.if_exists);
	assert_eq!(drop.sumtype.namespace[0].text(), "ns");
	assert_eq!(drop.sumtype.name.text(), "my_enum");
	assert!(drop.cascade);
}

#[test]
fn test_drop_durable_subscription_basic() {
	let bump = Bump::new();
	let source = "DROP DURABLE SUBSCRIPTION alice::orders_feed";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::DurableSubscription(drop) = result else {
		panic!("expected DurableSubscription")
	};
	assert!(!drop.if_exists);
	assert_eq!(drop.subscription.namespace[0].text(), "alice");
	assert_eq!(drop.subscription.name.text(), "orders_feed");
}

#[test]
fn test_drop_durable_subscription_if_exists() {
	let bump = Bump::new();
	let source = "DROP DURABLE SUBSCRIPTION IF EXISTS alice::orders_feed";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	let AstDrop::DurableSubscription(drop) = result else {
		panic!("expected DurableSubscription")
	};
	assert!(drop.if_exists);
	assert_eq!(drop.subscription.name.text(), "orders_feed");
}

#[test]
fn test_drop_durable_subscription_policy_stays_a_policy_drop() {
	let bump = Bump::new();
	let source = "DROP DURABLE SUBSCRIPTION POLICY orders_connect";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_drop().unwrap();

	assert!(matches!(result, AstDrop::Policy(_)));
}
