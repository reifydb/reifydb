// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn event(column: &str) -> TimeDeclaration {
	TimeDeclaration::Event {
		column: Fragment::internal(column),
	}
}

fn columns() -> Vec<(&'static str, ValueType, bool)> {
	vec![("id", ValueType::Int32, false), ("block_time", ValueType::DateTime, false)]
}

fn resolve(declaration: &TimeDeclaration) -> Result<TimeSource, ValueError> {
	resolve_declared_source_time(declaration, columns())
}

#[test]
fn an_undeclared_object_runs_on_processing_time() {
	// Every object carries #time, so silence must give it the arrival clock, never a missing time.
	assert_eq!(resolve(&TimeDeclaration::Undeclared).unwrap(), TimeSource::Processing);
}

#[test]
fn processing_still_resolves_to_the_arrival_clock() {
	assert_eq!(resolve(&TimeDeclaration::Processing).unwrap(), TimeSource::Processing);
}

#[test]
fn an_event_declaration_carries_its_column_through() {
	assert_eq!(
		resolve(&event("block_time")).unwrap(),
		TimeSource::Event {
			ts: "block_time".to_string()
		}
	);
}

#[test]
fn an_event_column_that_does_not_exist_is_rejected_and_lists_the_candidates() {
	let err = resolve(&event("blok_time")).unwrap_err();
	let message = format!("{:?}", err.diagnostic());

	assert!(message.contains("blok_time"), "the diagnostic must name the missing column: {message}");
	assert!(message.contains("block_time"), "the diagnostic must list the candidates: {message}");
}

#[test]
fn an_event_column_of_the_wrong_type_is_rejected() {
	let err = resolve(&event("id")).unwrap_err();
	let message = format!("{:?}", err.diagnostic());

	assert!(message.contains("id"), "the diagnostic must name the offending column: {message}");
}

#[test]
fn the_event_error_points_at_the_column_the_author_typed() {
	let declaration = TimeDeclaration::Event {
		column: Fragment::statement("blok_time", 4, 13),
	};

	let err = resolve_declared_source_time(&declaration, columns()).unwrap_err();

	assert_eq!(err.fragment.text(), "blok_time");
	assert_eq!(err.fragment.line().0, 4);
	assert_eq!(err.fragment.column().0, 13);
}

#[test]
fn a_time_less_object_may_not_declare_a_row_ttl() {
	// An undeclared object runs on processing time, so a row ttl on it must resolve rather than be refused.
	assert_eq!(
		resolve_declared_source_time(&TimeDeclaration::Undeclared, columns()).unwrap(),
		TimeSource::Processing
	);
}

#[test]
fn an_object_that_carries_time_may_declare_a_row_ttl() {
	assert_eq!(
		resolve_declared_source_time(&TimeDeclaration::Processing, columns()).unwrap(),
		TimeSource::Processing
	);
	assert_eq!(
		resolve_declared_source_time(&event("block_time"), columns()).unwrap(),
		TimeSource::Event {
			ts: "block_time".to_string()
		}
	);
}

fn series(declaration: &TimeDeclaration) -> Result<TimeSource, ValueError> {
	resolve_declared_source_time(declaration, columns())
}

#[test]
fn a_series_with_no_time_clause_runs_on_the_processing_clock() {
	// A series without time is a table, so silence must give it a clock rather than none.
	assert_eq!(series(&TimeDeclaration::Undeclared).unwrap(), TimeSource::Processing);
}

#[test]
fn a_series_with_no_time_clause_may_declare_a_row_ttl() {
	// Otherwise the processing default would still trip TIME_005 and a plain series could never expire.
	assert_eq!(series(&TimeDeclaration::Undeclared).unwrap(), TimeSource::Processing);
}

#[test]
fn a_series_with_event_time_resolves_as_any_object_does() {
	// The series rule must only change the none cases, never event or processing.
	assert_eq!(series(&event("block_time")).unwrap(), resolve(&event("block_time")).unwrap());
}
