// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn parse_qualified_name_simple() {
	assert_eq!(parse_qualified_name("table"), ("default".to_string(), "table".to_string()));
}

#[test]
fn parse_qualified_name_single_namespace() {
	assert_eq!(parse_qualified_name("ns::table"), ("ns".to_string(), "table".to_string()));
}

#[test]
fn parse_qualified_name_nested_namespace() {
	assert_eq!(parse_qualified_name("a::b::table"), ("a::b".to_string(), "table".to_string()));
}

#[test]
fn parse_qualified_name_deeply_nested_namespace() {
	assert_eq!(parse_qualified_name("a::b::c::table"), ("a::b::c".to_string(), "table".to_string()));
}

#[test]
fn parse_qualified_name_empty_string() {
	assert_eq!(parse_qualified_name(""), ("default".to_string(), "".to_string()));
}
