// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_routine::{
	function::in_process_functions_default,
	procedure::{clock::set::ClockSetProcedure, in_process_procedures_default},
};
use reifydb_routine_abi::{Procedure, registry::Routines};

fn registry() -> Routines {
	in_process_procedures_default(in_process_functions_default(Routines::builder())).configure()
}

#[test]
fn function_fallback_returns_same_arc_as_canonical() {
	let r = registry();
	let direct = r.get_function("math::abs").unwrap();
	let canonical = r.get_function("system::builtin::functions::math::abs").unwrap();
	assert!(Arc::ptr_eq(&direct, &canonical));
}

#[test]
fn procedure_fallback_returns_same_arc_as_canonical() {
	let r = registry();
	let direct = r.get_procedure("clock::set").unwrap();
	let canonical = r.get_procedure("system::builtin::procedures::clock::set").unwrap();
	assert!(Arc::ptr_eq(&direct, &canonical));
}

#[test]
fn procedure_multi_segment_fallback() {
	let r = registry();
	let direct = r.get_procedure("testing::events::dispatched").unwrap();
	let canonical = r.get_procedure("system::builtin::procedures::testing::events::dispatched").unwrap();
	assert!(Arc::ptr_eq(&direct, &canonical));
}

#[test]
fn unknown_namespace_returns_none() {
	let r = registry();
	assert!(r.get_function("nonexistent::foo").is_none());
	assert!(r.get_procedure("nonexistent::bar").is_none());
}

#[test]
fn unqualified_name_returns_none() {
	let r = registry();
	assert!(r.get_function("abs").is_none());
	assert!(r.get_procedure("set").is_none());
}

#[test]
fn alias_returns_same_arc_as_canonical() {
	let r = registry();
	let day = r.get_function("duration::day").unwrap();
	let days = r.get_function("duration::days").unwrap();
	assert!(Arc::ptr_eq(&day, &days));
}

#[test]
fn raw_registration_shadows_builtin() {
	let user_proc: Arc<dyn Procedure> = Arc::new(ClockSetProcedure::new());
	let r = in_process_procedures_default(Routines::builder()).register_procedure(user_proc.clone()).configure();
	let resolved = r.get_procedure("clock::set").unwrap();
	assert!(Arc::ptr_eq(&resolved, &user_proc));
}

#[test]
fn series_generate_is_found_only_as_a_generator_and_never_as_a_function() {
	// A generator back in the function map would be callable inside map or extend and change its row count.
	let r = registry();
	let direct = r.get_generator("series::generate").unwrap();
	let canonical = r.get_generator("system::builtin::generators::series::generate").unwrap();
	assert!(Arc::ptr_eq(&direct, &canonical));
	assert!(r.get_function("series::generate").is_none());
	assert!(r.get_scalar_function("series::generate").is_none());
	assert!(r.get_generator("math::abs").is_none());
	let listed: Vec<String> = r.list_generators().into_iter().map(|(name, _)| name).collect();
	assert_eq!(listed, vec!["series::generate".to_string()]);
}
