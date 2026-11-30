// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[derive(Debug, Clone, PartialEq)]
struct Test {
	name: String,
}

#[test]
fn test_basic_operations() {
	let multi = MultiVersionContainer::<Test>::new();

	assert!(multi.is_empty());
	assert_eq!(multi.len(), 0);
	assert!(multi.get_latest().is_none());

	let def1 = Test {
		name: "v1".to_string(),
	};
	multi.insert(1, def1.clone());
	assert!(!multi.is_empty());
	assert_eq!(multi.len(), 1);

	assert_eq!(multi.get(1), Some(def1.clone()));
	assert_eq!(multi.get(2), Some(def1.clone()));
	assert_eq!(multi.get_latest(), Some(def1.clone()));

	let def2 = Test {
		name: "v2".to_string(),
	};
	multi.insert(5, def2.clone());
	assert_eq!(multi.len(), 2);
	assert_eq!(multi.get(1), Some(def1.clone()));
	assert_eq!(multi.get(3), Some(def1.clone()));
	assert_eq!(multi.get(5), Some(def2.clone()));
	assert_eq!(multi.get(10), Some(def2.clone()));
	assert_eq!(multi.get_latest(), Some(def2.clone()));

	multi.remove(7);
	assert_eq!(multi.get(7), None);
	assert_eq!(multi.get(10), None);

	assert_eq!(multi.get_latest(), None);
}
