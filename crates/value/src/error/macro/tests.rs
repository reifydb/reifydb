// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{IntoDiagnostic, TypeError, ValueError},
	fragment::Fragment,
};

#[test]
fn test_error_macro() {
	let err = error!(TypeError::NanNotAllowed.into_diagnostic());

	assert!(matches!(err, ValueError(_)));

	let diagnostic = err.diagnostic();
	assert!(diagnostic.message.contains("NaN"));
}

#[test]
fn test_return_error_macro() {
	fn test_fn() -> Result<(), ValueError> {
		return_error!(TypeError::NanNotAllowed.into_diagnostic());
	}

	let result = test_fn();
	assert!(result.is_err());

	if let Err(err) = result {
		let diagnostic = err.diagnostic();
		assert!(diagnostic.message.contains("NaN"));
	}
}

#[test]
fn test_err_macro() {
	let result: Result<(), ValueError> = err!(TypeError::NanNotAllowed.into_diagnostic());

	assert!(result.is_err());

	if let Err(err) = result {
		let diagnostic = err.diagnostic();
		assert!(diagnostic.message.contains("NaN"));
	}
}

#[test]
fn test_error_macro_with_fragment() {
	let fragment = Fragment::statement("test fragment", 42, 10);

	let err = error!(TypeError::NanNotAllowed.into_diagnostic(), fragment.clone());

	assert!(matches!(err, ValueError(_)));

	let diagnostic = err.diagnostic();
	let fragment = diagnostic.fragment();
	assert!(fragment.is_some());
	if let Some(Fragment::Statement {
		line,
		column,
		..
	}) = fragment.as_ref()
	{
		assert_eq!(line.0, 42);
		assert_eq!(column.0, 10);
	}
}

#[test]
fn test_return_error_macro_with_fragment() {
	fn test_fn() -> Result<(), ValueError> {
		let fragment = Fragment::statement("error location", 100, 25);
		return_error!(TypeError::NanNotAllowed.into_diagnostic(), fragment);
	}

	let result = test_fn();
	assert!(result.is_err());

	if let Err(err) = result {
		let diagnostic = err.diagnostic();
		let fragment = diagnostic.fragment();
		assert!(fragment.is_some());
		if let Some(Fragment::Statement {
			line,
			column,
			..
		}) = fragment.as_ref()
		{
			assert_eq!(line.0, 100);
			assert_eq!(column.0, 25);
		}
	}
}

#[test]
fn test_err_macro_with_fragment() {
	let fragment = Fragment::statement("err fragment test", 200, 50);

	let result: Result<(), ValueError> = err!(TypeError::NanNotAllowed.into_diagnostic(), fragment);

	assert!(result.is_err());

	if let Err(err) = result {
		let diagnostic = err.diagnostic();
		let fragment = diagnostic.fragment();
		assert!(fragment.is_some());
		if let Some(Fragment::Statement {
			line,
			column,
			..
		}) = fragment.as_ref()
		{
			assert_eq!(line.0, 200);
			assert_eq!(column.0, 50);
		}
	}
}

#[test]
fn test_macros_with_closure_fragment() {
	let get_fragment = || Fragment::statement("closure fragment", 300, 75);

	let err = error!(TypeError::NanNotAllowed.into_diagnostic(), get_fragment());
	let diagnostic = err.diagnostic();
	let fragment = diagnostic.fragment();
	assert!(fragment.is_some());
	assert_eq!(fragment.as_ref().unwrap().line().0, 300);
}
