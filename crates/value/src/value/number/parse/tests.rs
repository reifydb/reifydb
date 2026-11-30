// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod i8 {
	use crate::{fragment::Fragment, value::number::parse::parse_primitive_int};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("0")), Ok(0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("42")), Ok(42));
	}

	#[test]
	fn test_valid_negative() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("-42")), Ok(-42));
	}

	#[test]
	fn test_valid_max() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("127")), Ok(127));
	}

	#[test]
	fn test_valid_min() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("-128")), Ok(-128));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_primitive_int::<i8>(Fragment::testing("128")).is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_primitive_int::<i8>(Fragment::testing("-129")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_primitive_int::<i8>(Fragment::testing("abc")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_primitive_int::<i8>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_invalid_whitespace() {
		assert!(parse_primitive_int::<i8>(Fragment::testing("   ")).is_err());
	}

	#[test]
	fn test_float_truncation_positive() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("42.9")), Ok(42));
	}

	#[test]
	fn test_float_truncation_negative() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("-42.9")), Ok(-42));
	}

	#[test]
	fn test_float_truncation_zero() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("0.0")), Ok(0));
	}

	#[test]
	fn test_float_truncation_negative_zero() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("-0.0")), Ok(0));
	}

	#[test]
	fn test_float_truncation_max() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("127.9")), Ok(127));
	}

	#[test]
	fn test_float_truncation_min() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("-128.9")), Ok(-128));
	}

	#[test]
	fn test_float_scientific_notation() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("1e+2")), Ok(100));
	}

	#[test]
	fn test_float_scientific_small() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("1.23e-1")), Ok(0));
	}

	#[test]
	fn test_float_overflow_positive() {
		assert!(parse_primitive_int::<i8>(Fragment::testing("128.0")).is_err());
	}

	#[test]
	fn test_float_overflow_negative() {
		assert!(parse_primitive_int::<i8>(Fragment::testing("-129.0")).is_err());
	}

	#[test]
	fn test_float_overflow_scientific() {
		assert!(parse_primitive_int::<i8>(Fragment::testing("1e3")).is_err());
	}

	#[test]
	fn test_invalid_float_format() {
		assert!(parse_primitive_int::<i8>(Fragment::testing("1.2.3")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing(" 42")), Ok(42));
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("42 ")), Ok(42));
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing(" 42 ")), Ok(42));
	}

	#[test]
	fn trimming_negative_leading_space() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing(" -42")), Ok(-42));
	}

	#[test]
	fn trimming_negative_trailing_space() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing("-42 ")), Ok(-42));
	}

	#[test]
	fn trimming_negative_both_spaces() {
		assert_eq!(parse_primitive_int::<i8>(Fragment::testing(" -42 ")), Ok(-42));
	}
}

mod i16 {
	use crate::{fragment::Fragment, value::number::parse::parse_primitive_int};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("0")), Ok(0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("1000")), Ok(1000));
	}

	#[test]
	fn test_valid_negative() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("-1000")), Ok(-1000));
	}

	#[test]
	fn test_valid_max() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("32767")), Ok(32767));
	}

	#[test]
	fn test_valid_min() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("-32768")), Ok(-32768));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_primitive_int::<i16>(Fragment::testing("32768")).is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_primitive_int::<i16>(Fragment::testing("-32769")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_primitive_int::<i16>(Fragment::testing("hello")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_primitive_int::<i16>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_float_truncation_positive() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("1000.7")), Ok(1000));
	}

	#[test]
	fn test_float_truncation_negative() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("-1000.7")), Ok(-1000));
	}

	#[test]
	fn test_float_truncation_max() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("32767.9")), Ok(32767));
	}

	#[test]
	fn test_float_truncation_min() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("-32768.9")), Ok(-32768));
	}

	#[test]
	fn test_float_scientific_notation() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("1.5e3")), Ok(1500));
	}

	#[test]
	fn test_float_overflow_positive() {
		assert!(parse_primitive_int::<i16>(Fragment::testing("32768.0")).is_err());
	}

	#[test]
	fn test_float_overflow_negative() {
		assert!(parse_primitive_int::<i16>(Fragment::testing("-32769.0")).is_err());
	}

	#[test]
	fn test_float_overflow_scientific() {
		assert!(parse_primitive_int::<i16>(Fragment::testing("1e5")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing(" 1000")), Ok(1000));
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("1000 ")), Ok(1000));
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing(" 1000 ")), Ok(1000));
	}

	#[test]
	fn trimming_negative_leading_space() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing(" -1000")), Ok(-1000));
	}

	#[test]
	fn trimming_negative_trailing_space() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing("-1000 ")), Ok(-1000));
	}

	#[test]
	fn trimming_negative_both_spaces() {
		assert_eq!(parse_primitive_int::<i16>(Fragment::testing(" -1000 ")), Ok(-1000));
	}
}

mod i32 {
	use crate::{fragment::Fragment, value::number::parse::parse_primitive_int};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("0")), Ok(0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("1000000")), Ok(1000000));
	}

	#[test]
	fn test_valid_negative() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("-1000000")), Ok(-1000000));
	}

	#[test]
	fn test_valid_max() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("2147483647")), Ok(2147483647));
	}

	#[test]
	fn test_valid_min() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("-2147483648")), Ok(-2147483648));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_primitive_int::<i32>(Fragment::testing("2147483648")).is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_primitive_int::<i32>(Fragment::testing("-2147483649")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_primitive_int::<i32>(Fragment::testing("not_a_number")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_primitive_int::<i32>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_float_truncation_positive() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("3.14")), Ok(3));
	}

	#[test]
	fn test_float_truncation_negative() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("-3.14")), Ok(-3));
	}

	#[test]
	fn test_float_truncation_zero() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("0.0")), Ok(0));
	}

	#[test]
	fn test_float_truncation_negative_zero() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("-0.0")), Ok(0));
	}

	#[test]
	fn test_float_truncation_large() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("42.999")), Ok(42));
	}

	#[test]
	fn test_float_scientific_notation() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("1e+2")), Ok(100));
	}

	#[test]
	fn test_float_scientific_decimal() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("2.5e3")), Ok(2500));
	}

	#[test]
	fn test_float_scientific_negative() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("-1.5e2")), Ok(-150));
	}

	#[test]
	fn test_float_scientific_small() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("1.23e-1")), Ok(0));
	}

	#[test]
	fn test_float_scientific_very_small() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("9.9e-1")), Ok(0));
	}

	#[test]
	fn test_float_overflow_positive() {
		assert!(parse_primitive_int::<i32>(Fragment::testing("2147483648.0")).is_err());
	}

	#[test]
	fn test_float_overflow_negative() {
		assert!(parse_primitive_int::<i32>(Fragment::testing("-2147483649.0")).is_err());
	}

	#[test]
	fn test_float_overflow_scientific() {
		assert!(parse_primitive_int::<i32>(Fragment::testing("1e10")).is_err());
	}

	#[test]
	fn test_invalid_float_format() {
		assert!(parse_primitive_int::<i32>(Fragment::testing("1.2.3")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing(" 123")), Ok(123));
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("123 ")), Ok(123));
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing(" 123 ")), Ok(123));
	}

	#[test]
	fn trimming_negative_leading_space() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing(" -456")), Ok(-456));
	}

	#[test]
	fn trimming_negative_trailing_space() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing("-456 ")), Ok(-456));
	}

	#[test]
	fn trimming_negative_both_spaces() {
		assert_eq!(parse_primitive_int::<i32>(Fragment::testing(" -456 ")), Ok(-456));
	}
}

mod i64 {
	use crate::{fragment::Fragment, value::number::parse::parse_primitive_int};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("0")), Ok(0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("1000000000")), Ok(1000000000));
	}

	#[test]
	fn test_valid_negative() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("-1000000000")), Ok(-1000000000));
	}

	#[test]
	fn test_valid_max() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("9223372036854775807")), Ok(i64::MAX));
	}

	#[test]
	fn test_valid_min() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("-9223372036854775808")), Ok(i64::MIN));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_primitive_int::<i64>(Fragment::testing("9223372036854775808")).is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_primitive_int::<i64>(Fragment::testing("-9223372036854775809")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_primitive_int::<i64>(Fragment::testing("invalid")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_primitive_int::<i64>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_float_truncation_positive() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("12345.67")), Ok(12345));
	}

	#[test]
	fn test_float_truncation_negative() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("-12345.67")), Ok(-12345));
	}

	#[test]
	fn test_float_scientific_notation() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("1e10")), Ok(10000000000));
	}

	#[test]
	fn test_float_scientific_large() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("9.223e18")), Ok(9223000000000000000));
	}

	#[test]
	fn test_float_overflow_positive() {
		assert!(parse_primitive_int::<i64>(Fragment::testing("1e19")).is_err());
	}

	#[test]
	fn test_float_overflow_negative() {
		assert!(parse_primitive_int::<i64>(Fragment::testing("-1e19")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing(" 1000000000")), Ok(1000000000));
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("1000000000 ")), Ok(1000000000));
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing(" 1000000000 ")), Ok(1000000000));
	}

	#[test]
	fn trimming_negative_leading_space() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing(" -1000000000")), Ok(-1000000000));
	}

	#[test]
	fn trimming_negative_trailing_space() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing("-1000000000 ")), Ok(-1000000000));
	}

	#[test]
	fn trimming_negative_both_spaces() {
		assert_eq!(parse_primitive_int::<i64>(Fragment::testing(" -1000000000 ")), Ok(-1000000000));
	}
}

mod i128 {
	use crate::{fragment::Fragment, value::number::parse::parse_primitive_int};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_primitive_int::<i128>(Fragment::testing("0")), Ok(0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(
			parse_primitive_int::<i128>(Fragment::testing("12345678901234567890")),
			Ok(12345678901234567890)
		);
	}

	#[test]
	fn test_valid_negative() {
		assert_eq!(
			parse_primitive_int::<i128>(Fragment::testing("-12345678901234567890")),
			Ok(-12345678901234567890)
		);
	}

	#[test]
	fn test_valid_max() {
		assert_eq!(parse_primitive_int::<i128>(Fragment::testing(i128::MAX.to_string())), Ok(i128::MAX));
	}

	#[test]
	fn test_valid_min() {
		assert_eq!(parse_primitive_int::<i128>(Fragment::testing(i128::MIN.to_string())), Ok(i128::MIN));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_primitive_int::<i128>(Fragment::testing("170141183460469231731687303715884105728"))
			.is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_primitive_int::<i128>(Fragment::testing("-170141183460469231731687303715884105729"))
			.is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_primitive_int::<i128>(Fragment::testing("abc")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_primitive_int::<i128>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_float_truncation_positive() {
		assert_eq!(parse_primitive_int::<i128>(Fragment::testing("123456789.123")), Ok(123456789));
	}

	#[test]
	fn test_float_truncation_negative() {
		assert_eq!(parse_primitive_int::<i128>(Fragment::testing("-123456789.123")), Ok(-123456789));
	}

	#[test]
	fn test_float_scientific_notation() {
		assert_eq!(parse_primitive_int::<i128>(Fragment::testing("1e20")), Ok(100000000000000000000));
	}

	#[test]
	fn test_float_overflow_positive() {
		assert!(parse_primitive_int::<i128>(Fragment::testing("1e40")).is_err());
	}

	#[test]
	fn test_float_overflow_negative() {
		assert!(parse_primitive_int::<i128>(Fragment::testing("-1e40")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(
			parse_primitive_int::<i128>(Fragment::testing(" 12345678901234567890")),
			Ok(12345678901234567890)
		);
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(
			parse_primitive_int::<i128>(Fragment::testing("12345678901234567890 ")),
			Ok(12345678901234567890)
		);
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(
			parse_primitive_int::<i128>(Fragment::testing(" 12345678901234567890 ")),
			Ok(12345678901234567890)
		);
	}

	#[test]
	fn trimming_negative_leading_space() {
		assert_eq!(
			parse_primitive_int::<i128>(Fragment::testing(" -12345678901234567890")),
			Ok(-12345678901234567890)
		);
	}

	#[test]
	fn trimming_negative_trailing_space() {
		assert_eq!(
			parse_primitive_int::<i128>(Fragment::testing("-12345678901234567890 ")),
			Ok(-12345678901234567890)
		);
	}

	#[test]
	fn trimming_negative_both_spaces() {
		assert_eq!(
			parse_primitive_int::<i128>(Fragment::testing(" -12345678901234567890 ")),
			Ok(-12345678901234567890)
		);
	}
}

mod u8 {
	use crate::{fragment::Fragment, value::number::parse::parse_primitive_uint};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing("0")), Ok(0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing("128")), Ok(128));
	}

	#[test]
	fn test_valid_max() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing("255")), Ok(255));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_primitive_uint::<u8>(Fragment::testing("256")).is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_primitive_uint::<u8>(Fragment::testing("-1")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_primitive_uint::<u8>(Fragment::testing("abc")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_primitive_uint::<u8>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_float_truncation_positive() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing("128.9")), Ok(128));
	}

	#[test]
	fn test_float_truncation_zero() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing("0.0")), Ok(0));
	}

	#[test]
	fn test_float_truncation_max() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing("255.9")), Ok(255));
	}

	#[test]
	fn test_float_scientific_notation() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing("2e2")), Ok(200));
	}

	#[test]
	fn test_float_scientific_small() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing("1.23e-1")), Ok(0));
	}

	#[test]
	fn test_float_negative() {
		assert!(parse_primitive_uint::<u8>(Fragment::testing("-1.5")).is_err());
	}

	#[test]
	fn test_float_negative_zero() {
		assert!(parse_primitive_uint::<u8>(Fragment::testing("-0.1")).is_err());
	}

	#[test]
	fn test_float_overflow_positive() {
		assert!(parse_primitive_uint::<u8>(Fragment::testing("256.0")).is_err());
	}

	#[test]
	fn test_float_overflow_scientific() {
		assert!(parse_primitive_uint::<u8>(Fragment::testing("1e3")).is_err());
	}

	#[test]
	fn test_invalid_float_format() {
		assert!(parse_primitive_uint::<u8>(Fragment::testing("1.2.3")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing(" 128")), Ok(128));
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing("128 ")), Ok(128));
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(parse_primitive_uint::<u8>(Fragment::testing(" 128 ")), Ok(128));
	}
}

mod u16 {
	use crate::{fragment::Fragment, value::number::parse::parse_primitive_uint};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_primitive_uint::<u16>(Fragment::testing("0")), Ok(0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(parse_primitive_uint::<u16>(Fragment::testing("32768")), Ok(32768));
	}

	#[test]
	fn test_valid_max() {
		assert_eq!(parse_primitive_uint::<u16>(Fragment::testing("65535")), Ok(65535));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_primitive_uint::<u16>(Fragment::testing("65536")).is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_primitive_uint::<u16>(Fragment::testing("-1")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_primitive_uint::<u16>(Fragment::testing("invalid")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_primitive_uint::<u16>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_float_truncation_positive() {
		assert_eq!(parse_primitive_uint::<u16>(Fragment::testing("32768.7")), Ok(32768));
	}

	#[test]
	fn test_float_truncation_max() {
		assert_eq!(parse_primitive_uint::<u16>(Fragment::testing("65535.9")), Ok(65535));
	}

	#[test]
	fn test_float_scientific_notation() {
		assert_eq!(parse_primitive_uint::<u16>(Fragment::testing("6.5e4")), Ok(65000));
	}

	#[test]
	fn test_float_negative() {
		assert!(parse_primitive_uint::<u16>(Fragment::testing("-100.0")).is_err());
	}

	#[test]
	fn test_float_overflow_positive() {
		assert!(parse_primitive_uint::<u16>(Fragment::testing("65536.0")).is_err());
	}

	#[test]
	fn test_float_overflow_scientific() {
		assert!(parse_primitive_uint::<u16>(Fragment::testing("1e5")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(parse_primitive_uint::<u16>(Fragment::testing(" 32768")), Ok(32768));
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(parse_primitive_uint::<u16>(Fragment::testing("32768 ")), Ok(32768));
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(parse_primitive_uint::<u16>(Fragment::testing(" 32768 ")), Ok(32768));
	}
}

mod u32 {
	use crate::{fragment::Fragment, value::number::parse::parse_primitive_uint};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing("0")), Ok(0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing("1000000")), Ok(1000000));
	}

	#[test]
	fn test_valid_max() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing("4294967295")), Ok(4294967295));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_primitive_uint::<u32>(Fragment::testing("4294967296")).is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_primitive_uint::<u32>(Fragment::testing("-1")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_primitive_uint::<u32>(Fragment::testing("text")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_primitive_uint::<u32>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_float_truncation_positive() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing("3.14")), Ok(3));
	}

	#[test]
	fn test_float_truncation_zero() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing("0.0")), Ok(0));
	}

	#[test]
	fn test_float_truncation_large() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing("42.999")), Ok(42));
	}

	#[test]
	fn test_float_scientific_notation() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing("1e+2")), Ok(100));
	}

	#[test]
	fn test_float_scientific_decimal() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing("2.5e3")), Ok(2500));
	}

	#[test]
	fn test_float_scientific_small() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing("1.23e-1")), Ok(0));
	}

	#[test]
	fn test_float_negative() {
		assert!(parse_primitive_uint::<u32>(Fragment::testing("-3.14")).is_err());
	}

	#[test]
	fn test_float_negative_small() {
		assert!(parse_primitive_uint::<u32>(Fragment::testing("-0.1")).is_err());
	}

	#[test]
	fn test_float_negative_scientific() {
		assert!(parse_primitive_uint::<u32>(Fragment::testing("-1e2")).is_err());
	}

	#[test]
	fn test_float_overflow_positive() {
		assert!(parse_primitive_uint::<u32>(Fragment::testing("4294967296.0")).is_err());
	}

	#[test]
	fn test_float_overflow_scientific() {
		assert!(parse_primitive_uint::<u32>(Fragment::testing("1e10")).is_err());
	}

	#[test]
	fn test_invalid_float_format() {
		assert!(parse_primitive_uint::<u32>(Fragment::testing("1.2.3")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing(" 1000000")), Ok(1000000));
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing("1000000 ")), Ok(1000000));
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(parse_primitive_uint::<u32>(Fragment::testing(" 1000000 ")), Ok(1000000));
	}
}

mod u64 {
	use crate::{fragment::Fragment, value::number::parse::parse_primitive_uint};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_primitive_uint::<u64>(Fragment::testing("0")), Ok(0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(parse_primitive_uint::<u64>(Fragment::testing("1000000000000")), Ok(1000000000000));
	}

	#[test]
	fn test_valid_max() {
		assert_eq!(parse_primitive_uint::<u64>(Fragment::testing("18446744073709551615")), Ok(u64::MAX));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_primitive_uint::<u64>(Fragment::testing("18446744073709551616")).is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_primitive_uint::<u64>(Fragment::testing("-1")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_primitive_uint::<u64>(Fragment::testing("not_valid")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_primitive_uint::<u64>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_float_truncation_positive() {
		assert_eq!(parse_primitive_uint::<u64>(Fragment::testing("123456789.123")), Ok(123456789));
	}

	#[test]
	fn test_float_scientific_notation() {
		assert_eq!(parse_primitive_uint::<u64>(Fragment::testing("1e12")), Ok(1000000000000));
	}

	#[test]
	fn test_float_negative() {
		assert!(parse_primitive_uint::<u64>(Fragment::testing("-1.0")).is_err());
	}

	#[test]
	fn test_float_overflow_positive() {
		assert!(parse_primitive_uint::<u64>(Fragment::testing("2e19")).is_err());
	}

	#[test]
	fn test_float_overflow_scientific() {
		assert!(parse_primitive_uint::<u64>(Fragment::testing("1e20")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(parse_primitive_uint::<u64>(Fragment::testing(" 1000000000000")), Ok(1000000000000));
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(parse_primitive_uint::<u64>(Fragment::testing("1000000000000 ")), Ok(1000000000000));
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(parse_primitive_uint::<u64>(Fragment::testing(" 1000000000000 ")), Ok(1000000000000));
	}
}

mod u128 {
	use crate::{fragment::Fragment, value::number::parse::parse_primitive_uint};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_primitive_uint::<u128>(Fragment::testing("0")), Ok(0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(
			parse_primitive_uint::<u128>(Fragment::testing("12345678901234567890")),
			Ok(12345678901234567890)
		);
	}

	#[test]
	fn test_valid_max() {
		assert_eq!(parse_primitive_uint::<u128>(Fragment::testing(u128::MAX.to_string())), Ok(u128::MAX));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_primitive_uint::<u128>(Fragment::testing("340282366920938463463374607431768211456"))
			.is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_primitive_uint::<u128>(Fragment::testing("-1")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_primitive_uint::<u128>(Fragment::testing("abc")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_primitive_uint::<u128>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_float_truncation_positive() {
		assert_eq!(parse_primitive_uint::<u128>(Fragment::testing("123456789.999")), Ok(123456789));
	}

	#[test]
	fn test_float_scientific_notation() {
		assert_eq!(parse_primitive_uint::<u128>(Fragment::testing("1e20")), Ok(100000000000000000000));
	}

	#[test]
	fn test_float_negative() {
		assert!(parse_primitive_uint::<u128>(Fragment::testing("-1.0")).is_err());
	}

	#[test]
	fn test_float_overflow_positive() {
		assert!(parse_primitive_uint::<u128>(Fragment::testing("1e40")).is_err());
	}

	#[test]
	fn test_float_overflow_scientific() {
		assert!(parse_primitive_uint::<u128>(Fragment::testing("1e50")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(
			parse_primitive_uint::<u128>(Fragment::testing(" 12345678901234567890")),
			Ok(12345678901234567890)
		);
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(
			parse_primitive_uint::<u128>(Fragment::testing("12345678901234567890 ")),
			Ok(12345678901234567890)
		);
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(
			parse_primitive_uint::<u128>(Fragment::testing(" 12345678901234567890 ")),
			Ok(12345678901234567890)
		);
	}
}

mod f32 {
	use crate::{fragment::Fragment, value::number::parse::parse_float};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_float::<f32>(Fragment::testing("0.0")), Ok(0.0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(parse_float::<f32>(Fragment::testing("1.5")), Ok(1.5));
	}

	#[test]
	fn test_valid_negative() {
		assert_eq!(parse_float::<f32>(Fragment::testing("-3.14")), Ok(-3.14));
	}

	#[test]
	fn test_valid_integer() {
		assert_eq!(parse_float::<f32>(Fragment::testing("42")), Ok(42.0));
	}

	#[test]
	fn test_valid_scientific() {
		assert_eq!(parse_float::<f32>(Fragment::testing("1e2")), Ok(100.0));
	}

	#[test]
	fn test_valid_scientific_negative() {
		assert_eq!(parse_float::<f32>(Fragment::testing("1e-2")), Ok(0.01));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_float::<f32>(Fragment::testing("3.5e38")).is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_float::<f32>(Fragment::testing("-3.5e38")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_float::<f32>(Fragment::testing("abc")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_float::<f32>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_invalid_whitespace() {
		assert!(parse_float::<f32>(Fragment::testing("   ")).is_err());
	}

	#[test]
	fn test_invalid_nan() {
		assert!(parse_float::<f32>(Fragment::testing("NaN")).is_err());
	}

	#[test]
	fn test_invalid_nan_lowercase() {
		assert!(parse_float::<f32>(Fragment::testing("nan")).is_err());
	}

	#[test]
	fn test_invalid_multiple_dots() {
		assert!(parse_float::<f32>(Fragment::testing("1.2.3")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(parse_float::<f32>(Fragment::testing(" 1.5")), Ok(1.5));
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(parse_float::<f32>(Fragment::testing("1.5 ")), Ok(1.5));
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(parse_float::<f32>(Fragment::testing(" 1.5 ")), Ok(1.5));
	}

	#[test]
	fn trimming_negative_leading_space() {
		assert_eq!(parse_float::<f32>(Fragment::testing(" -3.14")), Ok(-3.14));
	}

	#[test]
	fn trimming_negative_trailing_space() {
		assert_eq!(parse_float::<f32>(Fragment::testing("-3.14 ")), Ok(-3.14));
	}

	#[test]
	fn trimming_negative_both_spaces() {
		assert_eq!(parse_float::<f32>(Fragment::testing(" -3.14 ")), Ok(-3.14));
	}
}

mod f64 {
	use crate::{fragment::Fragment, value::number::parse::parse_float};

	#[test]
	fn test_valid_zero() {
		assert_eq!(parse_float::<f64>(Fragment::testing("0.0")), Ok(0.0));
	}

	#[test]
	fn test_valid_positive() {
		assert_eq!(parse_float::<f64>(Fragment::testing("1.23")), Ok(1.23));
	}

	#[test]
	fn test_valid_negative() {
		assert_eq!(parse_float::<f64>(Fragment::testing("-0.001")), Ok(-0.001));
	}

	#[test]
	fn test_valid_integer() {
		assert_eq!(parse_float::<f64>(Fragment::testing("42")), Ok(42.0));
	}

	#[test]
	fn test_valid_scientific() {
		assert_eq!(parse_float::<f64>(Fragment::testing("1e10")), Ok(1e10));
	}

	#[test]
	fn test_valid_scientific_negative() {
		assert_eq!(parse_float::<f64>(Fragment::testing("1e-10")), Ok(1e-10));
	}

	#[test]
	fn test_overflow_positive() {
		assert!(parse_float::<f64>(Fragment::testing("1e400")).is_err());
	}

	#[test]
	fn test_overflow_negative() {
		assert!(parse_float::<f64>(Fragment::testing("-1e400")).is_err());
	}

	#[test]
	fn test_invalid_text() {
		assert!(parse_float::<f64>(Fragment::testing("abc")).is_err());
	}

	#[test]
	fn test_invalid_empty() {
		assert!(parse_float::<f64>(Fragment::testing("")).is_err());
	}

	#[test]
	fn test_invalid_whitespace() {
		assert!(parse_float::<f64>(Fragment::testing("   ")).is_err());
	}

	#[test]
	fn test_invalid_nan() {
		assert!(parse_float::<f64>(Fragment::testing("NaN")).is_err());
	}

	#[test]
	fn test_invalid_nan_mixed_case() {
		assert!(parse_float::<f64>(Fragment::testing("NaN")).is_err());
	}

	#[test]
	fn test_invalid_multiple_dots() {
		assert!(parse_float::<f64>(Fragment::testing("1.2.3")).is_err());
	}

	#[test]
	fn trimming_leading_space() {
		assert_eq!(parse_float::<f64>(Fragment::testing(" 1.23")), Ok(1.23));
	}

	#[test]
	fn trimming_trailing_space() {
		assert_eq!(parse_float::<f64>(Fragment::testing("1.23 ")), Ok(1.23));
	}

	#[test]
	fn trimming_both_spaces() {
		assert_eq!(parse_float::<f64>(Fragment::testing(" 1.23 ")), Ok(1.23));
	}

	#[test]
	fn trimming_negative_leading_space() {
		assert_eq!(parse_float::<f64>(Fragment::testing(" -0.001")), Ok(-0.001));
	}

	#[test]
	fn trimming_negative_trailing_space() {
		assert_eq!(parse_float::<f64>(Fragment::testing("-0.001 ")), Ok(-0.001));
	}

	#[test]
	fn trimming_negative_both_spaces() {
		assert_eq!(parse_float::<f64>(Fragment::testing(" -0.001 ")), Ok(-0.001));
	}
}
