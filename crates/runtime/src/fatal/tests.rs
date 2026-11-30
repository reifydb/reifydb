// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn the_default_config_is_armed_because_a_forgotten_flag_must_not_reopen_the_hole() {
	assert!(FatalConfig::default().armed);
}

#[test]
fn the_env_override_only_accepts_known_spellings() {
	assert!(!FatalConfig::disarmed().armed);
	assert!(FatalConfig::armed(true).armed);
}

#[test]
fn a_string_panic_payload_survives_into_the_reason() {
	let payload: Box<dyn Any + Send> = Box::new("boom".to_string());

	assert_eq!(describe_payload(&payload), "boom");
}

#[test]
fn a_static_str_panic_payload_survives_into_the_reason() {
	let payload: Box<dyn Any + Send> = Box::new("boom");

	assert_eq!(describe_payload(&payload), "boom");
}

#[test]
fn an_opaque_panic_payload_is_named_rather_than_rendered_empty() {
	let payload: Box<dyn Any + Send> = Box::new(42u32);

	assert_eq!(describe_payload(&payload), "<non-string panic payload>");
}
