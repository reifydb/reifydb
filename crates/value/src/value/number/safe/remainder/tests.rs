// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

macro_rules! signed_unsigned {
        ($($t:ty => $mod:ident),*) => {
            $(
                mod $mod {
                    use super::super::SafeRemainder;

                    #[test]
                    fn checked_rem_happy() {
                        let x: $t = 10;
                        let y: $t = 3;
                        assert_eq!(SafeRemainder::checked_rem(&x, &y), Some(1));
                    }

                    #[test]
                    fn checked_rem_zero() {
                        let x: $t = 10;
                        let y: $t = 0;
                        assert_eq!(SafeRemainder::checked_rem(&x, &y), None);
                    }

                    #[test]
                    fn saturating_rem_happy() {
                        let x: $t = 10;
                        let y: $t = 3;
                        assert_eq!(SafeRemainder::saturating_rem(&x, &y), 1);
                    }

                    #[test]
                    fn saturating_rem_zero() {
                        let x: $t = 10;
                        let y: $t = 0;
                        assert_eq!(SafeRemainder::saturating_rem(&x, &y), 0);
                    }

                    #[test]
                    fn wrapping_rem_happy() {
                        let x: $t = 10;
                        let y: $t = 3;
                        assert_eq!(SafeRemainder::wrapping_rem(&x, &y), 1);
                    }

                    #[test]
                    fn wrapping_rem_zero() {
                        let x: $t = 10;
                        let y: $t = 0;
                        assert_eq!(SafeRemainder::wrapping_rem(&x, &y), 0);
                    }
                }
            )*
        };
    }

signed_unsigned!(
    i8 => i8,
    i16 => i16,
    i32 => i32,
    i64 => i64,
    i128 => i128,
    u8 => u8,
    u16 => u16,
    u32 => u32,
    u64 => u64,
    u128 => u128
);

mod signed_overflow {
	use crate::value::number::safe::remainder::SafeRemainder;

	#[test]
	fn checked_rem_min_negative_one() {
		assert_eq!(SafeRemainder::checked_rem(&i8::MIN, &-1), None);
		assert_eq!(SafeRemainder::checked_rem(&i16::MIN, &-1), None);
		assert_eq!(SafeRemainder::checked_rem(&i32::MIN, &-1), None);
		assert_eq!(SafeRemainder::checked_rem(&i64::MIN, &-1), None);
		assert_eq!(SafeRemainder::checked_rem(&i128::MIN, &-1), None);
	}

	#[test]
	fn saturating_rem_min_negative_one() {
		assert_eq!(SafeRemainder::saturating_rem(&i8::MIN, &-1), 0);
		assert_eq!(SafeRemainder::saturating_rem(&i16::MIN, &-1), 0);
		assert_eq!(SafeRemainder::saturating_rem(&i32::MIN, &-1), 0);
		assert_eq!(SafeRemainder::saturating_rem(&i64::MIN, &-1), 0);
		assert_eq!(SafeRemainder::saturating_rem(&i128::MIN, &-1), 0);
	}

	#[test]
	fn wrapping_rem_min_negative_one() {
		assert_eq!(SafeRemainder::wrapping_rem(&i8::MIN, &-1), 0);
		assert_eq!(SafeRemainder::wrapping_rem(&i16::MIN, &-1), 0);
		assert_eq!(SafeRemainder::wrapping_rem(&i32::MIN, &-1), 0);
		assert_eq!(SafeRemainder::wrapping_rem(&i64::MIN, &-1), 0);
		assert_eq!(SafeRemainder::wrapping_rem(&i128::MIN, &-1), 0);
	}
}

mod f32 {
	use crate::value::number::safe::remainder::SafeRemainder;

	#[test]
	fn checked_rem_happy() {
		let x: f32 = 10.5;
		let y: f32 = 3.0;
		assert_eq!(SafeRemainder::checked_rem(&x, &y), Some(1.5));
	}

	#[test]
	fn checked_rem_zero() {
		let x: f32 = 10.0;
		let y: f32 = 0.0;
		assert_eq!(SafeRemainder::checked_rem(&x, &y), None);
	}

	#[test]
	fn checked_rem_nan() {
		let x: f32 = f32::NAN;
		let y: f32 = 3.0;
		assert!(SafeRemainder::checked_rem(&x, &y).unwrap().is_nan());

		let x: f32 = 10.0;
		let y: f32 = f32::NAN;
		assert!(SafeRemainder::checked_rem(&x, &y).unwrap().is_nan());
	}

	#[test]
	fn saturating_rem_happy() {
		let x: f32 = 10.5;
		let y: f32 = 3.0;
		assert_eq!(SafeRemainder::saturating_rem(&x, &y), 1.5);
	}

	#[test]
	fn saturating_rem_zero() {
		let x: f32 = 10.0;
		let y: f32 = 0.0;
		assert_eq!(SafeRemainder::saturating_rem(&x, &y), 0.0);
	}

	#[test]
	fn saturating_rem_nan() {
		let x: f32 = f32::NAN;
		let y: f32 = 3.0;
		assert_eq!(SafeRemainder::saturating_rem(&x, &y), 0.0);
	}

	#[test]
	fn wrapping_rem_happy() {
		let x: f32 = 10.5;
		let y: f32 = 3.0;
		assert_eq!(SafeRemainder::wrapping_rem(&x, &y), 1.5);
	}

	#[test]
	fn wrapping_rem_zero() {
		let x: f32 = 10.0;
		let y: f32 = 0.0;
		assert_eq!(SafeRemainder::wrapping_rem(&x, &y), 0.0);
	}

	#[test]
	fn wrapping_rem_infinity() {
		let x: f32 = f32::INFINITY;
		let y: f32 = 3.0;
		let result = SafeRemainder::wrapping_rem(&x, &y);
		assert_eq!(result, 0.0);
	}
}

mod f64 {
	use crate::value::number::safe::remainder::SafeRemainder;

	#[test]
	fn checked_rem_happy() {
		let x: f64 = 10.5;
		let y: f64 = 3.0;
		assert_eq!(SafeRemainder::checked_rem(&x, &y), Some(1.5));
	}

	#[test]
	fn checked_rem_zero() {
		let x: f64 = 10.0;
		let y: f64 = 0.0;
		assert_eq!(SafeRemainder::checked_rem(&x, &y), None);
	}

	#[test]
	fn checked_rem_nan() {
		let x: f64 = f64::NAN;
		let y: f64 = 3.0;
		assert!(SafeRemainder::checked_rem(&x, &y).unwrap().is_nan());

		let x: f64 = 10.0;
		let y: f64 = f64::NAN;
		assert!(SafeRemainder::checked_rem(&x, &y).unwrap().is_nan());
	}

	#[test]
	fn saturating_rem_happy() {
		let x: f64 = 10.5;
		let y: f64 = 3.0;
		assert_eq!(SafeRemainder::saturating_rem(&x, &y), 1.5);
	}

	#[test]
	fn saturating_rem_zero() {
		let x: f64 = 10.0;
		let y: f64 = 0.0;
		assert_eq!(SafeRemainder::saturating_rem(&x, &y), 0.0);
	}

	#[test]
	fn saturating_rem_nan() {
		let x: f64 = f64::NAN;
		let y: f64 = 3.0;
		assert_eq!(SafeRemainder::saturating_rem(&x, &y), 0.0);
	}

	#[test]
	fn wrapping_rem_happy() {
		let x: f64 = 10.5;
		let y: f64 = 3.0;
		assert_eq!(SafeRemainder::wrapping_rem(&x, &y), 1.5);
	}

	#[test]
	fn wrapping_rem_zero() {
		let x: f64 = 10.0;
		let y: f64 = 0.0;
		assert_eq!(SafeRemainder::wrapping_rem(&x, &y), 0.0);
	}

	#[test]
	fn wrapping_rem_infinity() {
		let x: f64 = f64::INFINITY;
		let y: f64 = 3.0;
		let result = SafeRemainder::wrapping_rem(&x, &y);
		assert_eq!(result, 0.0);
	}
}
