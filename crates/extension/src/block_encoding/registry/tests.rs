// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_schema::FieldRef;
use reifydb_value::{error::ValueError, value::Value};

use super::BlockEncodings;
use crate::block_encoding::{BlockEncoding, BoundBlockEncoding};

struct Fixed(u32);

impl BlockEncoding for Fixed {
	fn version(&self) -> u32 {
		self.0
	}

	fn bind(
		&self,
		_user: &[FieldRef],
		_config: &[(String, Value)],
	) -> Result<Box<dyn BoundBlockEncoding>, ValueError> {
		unreachable!("registry tests never bind")
	}
}

#[test]
fn an_unregistered_name_is_not_found() {
	assert!(BlockEncodings::empty().get("delta").is_none());
	let registry = BlockEncodings::builder().register("a", || Fixed(1)).configure();
	assert!(registry.get("b").is_none());
}

#[test]
fn each_name_resolves_to_its_own_encoding() {
	let registry = BlockEncodings::builder().register("a", || Fixed(1)).register("b", || Fixed(2)).configure();
	assert_eq!(registry.get("a").unwrap().version(), 1);
	assert_eq!(registry.get("b").unwrap().version(), 2);
}

#[test]
fn clones_share_one_registry() {
	let registry = BlockEncodings::builder().register("a", || Fixed(1)).configure();
	let clone = registry.clone();
	assert_eq!(clone.get("a").unwrap().version(), 1);
}

#[test]
#[should_panic(expected = "block encoding 'a' registered twice")]
fn a_second_register_under_one_name_panics() {
	let _ = BlockEncodings::builder().register("a", || Fixed(1)).register("a", || Fixed(2));
}
