// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_parse_exact() {
	let filter = InterceptFilter::parse("myns.users");
	assert_eq!(filter.namespace, Some("myns".to_string()));
	assert_eq!(filter.name, Some("users".to_string()));
	assert!(filter.matches("myns", "users"));
	assert!(!filter.matches("myns", "orders"));
	assert!(!filter.matches("other", "users"));
}

#[test]
fn test_parse_namespace_wildcard() {
	let filter = InterceptFilter::parse("myns.*");
	assert_eq!(filter.namespace, Some("myns".to_string()));
	assert_eq!(filter.name, None);
	assert!(filter.matches("myns", "users"));
	assert!(filter.matches("myns", "orders"));
	assert!(!filter.matches("other", "users"));
}

#[test]
fn test_parse_name_wildcard() {
	let filter = InterceptFilter::parse("*.users");
	assert_eq!(filter.namespace, None);
	assert_eq!(filter.name, Some("users".to_string()));
	assert!(filter.matches("myns", "users"));
	assert!(filter.matches("other", "users"));
	assert!(!filter.matches("myns", "orders"));
}

#[test]
fn test_parse_all() {
	let filter = InterceptFilter::parse("*");
	assert!(filter.is_all());
	assert!(filter.matches("any", "thing"));
}

#[test]
fn test_all() {
	let filter = InterceptFilter::all();
	assert!(filter.is_all());
	assert!(filter.matches("any", "thing"));
}
