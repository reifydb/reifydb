// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn register_and_resolve_round_trip() {
	register(0xDEAD_BEEF, "test::span::name");
	assert_eq!(resolve(0xDEAD_BEEF), Some("test::span::name"));
}

#[test]
fn unregistered_resolves_to_none() {
	assert_eq!(resolve(0xCAFE_BABE_C0DE_1234), None);
}

#[test]
fn register_is_idempotent_first_write_wins() {
	register(0x4242, "first");
	register(0x4242, "second");
	assert_eq!(resolve(0x4242), Some("first"));
}
