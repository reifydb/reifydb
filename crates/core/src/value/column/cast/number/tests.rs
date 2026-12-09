// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod convert {
	use std::mem;

	use reifydb_value::{
		error::ValueError,
		fragment::{Fragment, LazyFragment},
		value::{
			column_view::ColumnView,
			number::safe::convert::SafeConvert,
			value_type::{ValueType, get::GetType},
		},
	};

	use crate::value::{cast::convert::Convert, column::cast::number::numeric::convert_vec};

	#[test]
	fn test_promote_ok() {
		let data = [1i8, 2i8];
		let ctx = TestCtx::new();

		let column = convert_vec::<i8, i16>(
			&data,
			"x",
			&ctx,
			Fragment::testing_empty,
			ValueType::Int16,
			|col, v| col.push::<i16>(v),
		)
		.unwrap();
		let result = ColumnView::try_from(&column).unwrap();

		let slice: &[i16] = result.as_slice();
		assert_eq!(slice, &[1i16, 2i16]);
	}

	#[test]
	fn test_promote_none_maps_to_undefined() {
		let data = [42i8];
		let ctx = TestCtx::new();

		let column = convert_vec::<i8, i16>(
			&data,
			"x",
			&ctx,
			Fragment::testing_empty,
			ValueType::Int16,
			|col, v| col.push::<i16>(v),
		)
		.unwrap();
		let result = ColumnView::try_from(&column).unwrap();

		assert!(!result.is_defined(0));
	}

	#[test]
	fn test_promote_valid_input_is_defined() {
		let data = [1i8];
		let ctx = TestCtx::new();

		let column = convert_vec::<i8, i16>(
			&data,
			"x",
			&ctx,
			Fragment::testing_empty,
			ValueType::Int16,
			|col, v| col.push::<i16>(v),
		)
		.unwrap();
		let result = ColumnView::try_from(&column).unwrap();

		assert!(result.is_defined(0));
		let slice = result.as_slice::<i16>();
		assert_eq!(slice, &[1i16]);
	}

	#[test]
	fn test_promote_conversion_failure_is_undefined() {
		let data = [1i8, 42i8, 3i8, 4i8];
		let ctx = TestCtx::new();

		let column = convert_vec::<i8, i16>(
			&data,
			"x",
			&ctx,
			Fragment::testing_empty,
			ValueType::Int16,
			|col, v| col.push::<i16>(v),
		)
		.unwrap();
		let result = ColumnView::try_from(&column).unwrap();

		let slice = result.as_slice::<i16>();
		assert_eq!(slice, &[1i16, 0, 3i16, 4i16]);
		assert!(result.is_defined(0));
		assert!(!result.is_defined(1));
		assert!(result.is_defined(2));
		assert!(result.is_defined(3));
	}

	struct TestCtx;

	impl TestCtx {
		fn new() -> Self {
			Self
		}
	}

	impl Convert for &TestCtx {
		fn convert<From, To>(&self, val: From, _fragment: impl LazyFragment) -> Result<Option<To>, ValueError>
		where
			From: SafeConvert<To> + GetType,
			To: GetType,
		{
			if mem::size_of::<From>() == 1 {
				// SAFETY: the size check above pins From to a one-byte integer, so it is
				// layout-compatible with i8 and the copy reads only initialized bytes.
				let raw: i8 = unsafe { mem::transmute_copy(&val) };
				if raw == 42 {
					return Ok(None);
				}
			} else if mem::size_of::<From>() == 2 {
				// SAFETY: the size check above pins From to a two-byte integer, so it is
				// layout-compatible with i16 and the copy reads only initialized bytes.
				let raw: i16 = unsafe { mem::transmute_copy(&val) };
				if raw == 42 {
					return Ok(None);
				}
			}
			Ok(Some(val.checked_convert().unwrap()))
		}
	}

	#[test]
	fn test_demote_ok() {
		let data = [1i16, 2i16];
		let ctx = TestCtx::new();

		let column =
			convert_vec::<i16, i8>(&data, "x", &ctx, Fragment::testing_empty, ValueType::Int8, |col, v| {
				col.push::<i8>(v)
			})
			.unwrap();
		let result = ColumnView::try_from(&column).unwrap();

		let slice: &[i8] = result.as_slice();
		assert_eq!(slice, &[1i8, 2i8]);
		assert!(result.is_defined(0));
		assert!(result.is_defined(1));
	}

	#[test]
	fn test_demote_none_maps_to_undefined() {
		let data = [42i16];
		let ctx = TestCtx::new();

		let column =
			convert_vec::<i16, i8>(&data, "x", &ctx, Fragment::testing_empty, ValueType::Int8, |col, v| {
				col.push::<i8>(v)
			})
			.unwrap();
		let result = ColumnView::try_from(&column).unwrap();

		assert!(!result.is_defined(0));
	}

	#[test]
	fn test_demote_valid_input_is_defined() {
		let data = [1i16];
		let ctx = TestCtx::new();

		let column =
			convert_vec::<i16, i8>(&data, "x", &ctx, Fragment::testing_empty, ValueType::Int8, |col, v| {
				col.push::<i8>(v)
			})
			.unwrap();
		let result = ColumnView::try_from(&column).unwrap();

		assert!(result.is_defined(0));
		let slice: &[i8] = result.as_slice();
		assert_eq!(slice, &[1i8]);
	}

	#[test]
	fn test_demote_conversion_failure_is_undefined() {
		let data = [1i16, 42i16, 3i16, 4i16];
		let ctx = TestCtx::new();

		let column =
			convert_vec::<i16, i8>(&data, "x", &ctx, Fragment::testing_empty, ValueType::Int8, |col, v| {
				col.push::<i8>(v)
			})
			.unwrap();
		let result = ColumnView::try_from(&column).unwrap();

		let slice: &[i8] = result.as_slice();
		assert_eq!(slice, &[1i8, 0, 3i8, 4i8]);
		assert!(result.is_defined(0));
		assert!(!result.is_defined(1));
		assert!(result.is_defined(2));
		assert!(result.is_defined(3));
	}
}
