// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, fmt::Debug};

use super::ExtensionParams;
use crate::{error::ValueError, value::Value};

pub fn config(pairs: Vec<(&str, Value)>) -> ExtensionParams {
	let values: HashMap<String, Value> = pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
	ExtensionParams::new("test_op", values)
}

pub fn rejected<T: Debug>(result: Result<T, ValueError>, key: &str) -> String {
	let error = result.unwrap_err();
	assert!(error.message.contains(&format!("'{key}'")), "{} does not name '{key}'", error.message);
	error.code.clone()
}

#[test]
fn a_missing_required_param_is_refused_with_operator_key_and_expected_type() {
	let error = config(vec![]).require_f64("max_leg_ratio").unwrap_err();
	assert_eq!(error.code, "CONV_005");
	assert_eq!(error.message, "test_op: required param 'max_leg_ratio' is missing, expected a number");
	assert_eq!(error.help.as_deref(), Some("Add the param to the operator's apply block"));
}

#[test]
fn a_wrong_typed_param_is_refused_and_never_replaced_by_the_default() {
	let cfg = config(vec![("max_leg_ratio", Value::utf8("abc"))]);
	let error = cfg.f64_or("max_leg_ratio", 1.5).unwrap_err();
	assert_eq!(error.code, "CONV_006");
	assert_eq!(error.message, "test_op: param 'max_leg_ratio' is Utf8, expected a number");
	assert_eq!(error.help.as_deref(), Some("Check the param's value in the operator's apply block"));
	assert_eq!(cfg.f64("max_leg_ratio").unwrap_err().code, "CONV_006", "the plain reader must refuse it too");
	assert_eq!(
		cfg.require_f64("max_leg_ratio").unwrap_err().code,
		"CONV_006",
		"a wrong type is never reported as missing"
	);
}

#[test]
fn an_out_of_range_param_is_refused_and_never_replaced_by_the_default() {
	let cfg = config(vec![("depth", Value::Uint16(300))]);
	let error = cfg.u8_or("depth", 10).unwrap_err();
	assert_eq!(error.code, "CONV_007");
	assert_eq!(error.message, "test_op: param 'depth' value 300 is out of range for u8");
	assert_eq!(error.help.as_deref(), Some("Check the param's value in the operator's apply block"));
}

#[test]
fn a_none_param_reads_as_not_set() {
	let cfg = config(vec![("k", Value::none())]);
	assert_eq!(cfg.f64("k").unwrap(), None);
	assert_eq!(cfg.f64_or("k", 0.5).unwrap(), 0.5);
	assert_eq!(cfg.require_f64("k").unwrap_err().code, "CONV_005", "a required none param is missing");
}

#[test]
fn an_absent_param_still_takes_the_default() {
	let cfg = config(vec![]);
	assert_eq!(cfg.f64("k").unwrap(), None);
	assert_eq!(cfg.f64_or("k", 0.5).unwrap(), 0.5);
	assert_eq!(cfg.str_or("k", "slot").unwrap(), "slot");
}

#[test]
fn reading_a_param_the_operator_does_not_declare_is_refused() {
	// Falling back to the default would hide a forgotten line of the declaration.
	let cfg = config(vec![("price", Value::utf8("vwap"))]).declaring(["price"]);
	let error = cfg.str_or("min_change", "slot").unwrap_err();
	assert_eq!(error.code, "CONV_010");
	assert_eq!(error.message, "test_op reads the param 'min_change', but does not declare it");
	for error in [
		cfg.f64("min_change").unwrap_err(),
		cfg.duration("min_change").unwrap_err(),
		cfg.get("min_change").unwrap_err(),
		cfg.contains("min_change").unwrap_err(),
		cfg.dictionary_id("min_change").unwrap_err(),
	] {
		assert_eq!(error.code, "CONV_010", "every reader must refuse it");
	}
	assert_eq!(cfg.require_f64("min_change").unwrap_err().code, "CONV_010", "it is not a missing param");
}

#[test]
fn a_declared_param_reads_as_before() {
	// A declaration must never change a value or make an absent param an error.
	let cfg = config(vec![("price", Value::utf8("vwap"))]).declaring(["price", "min_change"]);
	assert_eq!(cfg.require_str("price").unwrap(), "vwap");
	assert_eq!(cfg.get("price").unwrap(), Some(&Value::utf8("vwap")));
	assert_eq!(cfg.get("min_change").unwrap(), None);
	assert!(!cfg.contains("min_change").unwrap());
	assert_eq!(cfg.f64_or("min_change", 0.5).unwrap(), 0.5);
	assert_eq!(cfg.name(), "test_op");
}

#[test]
fn an_empty_declaration_refuses_every_read() {
	// An operator that declares nothing takes nothing, an empty list must not switch the check off.
	assert_eq!(config(vec![]).declaring([]).get("price").unwrap_err().code, "CONV_010");
}

#[test]
fn params_without_a_declaration_can_be_read_freely() {
	// Procedures use the same type and declare nothing.
	assert_eq!(config(vec![]).get("price").unwrap(), None);
}
