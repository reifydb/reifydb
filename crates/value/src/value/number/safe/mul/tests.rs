// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

macro_rules! signed_unsigned {
        ($($t:ty => $mod:ident),*) => {
            $(
                mod $mod {
                    use super::super::SafeMul;

                    #[test]
                    fn checked_mul_happy() {
                        let x: $t = 10;
                        let y: $t = 2;
                        assert_eq!(SafeMul::checked_mul(&x, &y), Some(20));
                    }

                    #[test]
                    fn checked_mul_unhappy() {
                        let x: $t = <$t>::MAX;
                        let y: $t = 2;
                        assert_eq!(SafeMul::checked_mul(&x, &y), None);
                    }

                    #[test]
                    fn saturating_mul_happy() {
                        let x: $t = 10;
                        let y: $t = 2;
                        assert_eq!(SafeMul::saturating_mul(&x, &y), 20);
                    }

                    #[test]
                    fn saturating_mul_unhappy() {
                        let x: $t = <$t>::MAX;
                        let y: $t = 2;
                        assert_eq!(SafeMul::saturating_mul(&x, &y), <$t>::MAX);
                    }

                    #[test]
                    fn wrapping_mul_happy() {
                        let x: $t = 10;
                        let y: $t = 2;
                        assert_eq!(SafeMul::wrapping_mul(&x, &y), 20);
                    }

                    #[test]
                    fn wrapping_mul_unhappy() {
                        let x: $t = <$t>::MAX;
                        let y: $t = 2;
                        assert_eq!(SafeMul::wrapping_mul(&x, &y), <$t>::wrapping_mul(<$t>::MAX, 2));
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

mod f32 {
	use crate::value::number::safe::mul::SafeMul;

	#[test]
	fn checked_mul_happy() {
		let x: f32 = 10.0;
		let y: f32 = 2.0;
		assert_eq!(SafeMul::checked_mul(&x, &y), Some(20.0));
	}

	#[test]
	fn checked_mul_unhappy() {
		let x: f32 = f32::MAX;
		let y: f32 = 2.0;
		assert_eq!(SafeMul::checked_mul(&x, &y), None);
	}

	#[test]
	fn saturating_mul_happy() {
		let x: f32 = 10.0;
		let y: f32 = 2.0;
		assert_eq!(SafeMul::saturating_mul(&x, &y), 20.0);
	}

	#[test]
	fn saturating_mul_unhappy() {
		let x: f32 = f32::MAX;
		let y: f32 = 2.0;
		assert_eq!(SafeMul::saturating_mul(&x, &y), f32::MAX);
	}

	#[test]
	fn wrapping_mul_happy() {
		let x: f32 = 10.0;
		let y: f32 = 2.0;
		assert_eq!(SafeMul::wrapping_mul(&x, &y), 20.0);
	}

	#[test]
	fn wrapping_mul_unhappy() {
		let x: f32 = f32::MAX;
		let y: f32 = 2.0;
		let result = SafeMul::wrapping_mul(&x, &y);
		assert!(result.is_finite());
		assert!(result > 0.0);
		assert_eq!(result, f32::MAX / 2.0);
	}

	#[test]
	fn wrapping_mul_negative() {
		let x: f32 = f32::MAX;
		let y: f32 = -2.0;
		let result = SafeMul::wrapping_mul(&x, &y);
		assert!(result.is_finite());
		assert!(result < 0.0);
		assert_eq!(result, -(f32::MAX / 2.0));
	}
}

mod f64 {
	use crate::value::number::safe::mul::SafeMul;

	#[test]
	fn checked_mul_happy() {
		let x: f64 = 10.0;
		let y: f64 = 2.0;
		assert_eq!(SafeMul::checked_mul(&x, &y), Some(20.0));
	}

	#[test]
	fn checked_mul_unhappy() {
		let x: f64 = f64::MAX;
		let y: f64 = 2.0;
		assert_eq!(SafeMul::checked_mul(&x, &y), None);
	}

	#[test]
	fn saturating_mul_happy() {
		let x: f64 = 10.0;
		let y: f64 = 2.0;
		assert_eq!(SafeMul::saturating_mul(&x, &y), 20.0);
	}

	#[test]
	fn saturating_mul_unhappy() {
		let x: f64 = f64::MAX;
		let y: f64 = 2.0;
		assert_eq!(SafeMul::saturating_mul(&x, &y), f64::MAX);
	}

	#[test]
	fn wrapping_mul_happy() {
		let x: f64 = 10.0;
		let y: f64 = 2.0;
		assert_eq!(SafeMul::wrapping_mul(&x, &y), 20.0);
	}

	#[test]
	fn wrapping_mul_unhappy() {
		let x: f64 = f64::MAX;
		let y: f64 = 2.0;
		let result = SafeMul::wrapping_mul(&x, &y);
		assert!(result.is_finite());
		assert!(result > 0.0);
		assert_eq!(result, f64::MAX / 2.0);
	}

	#[test]
	fn wrapping_mul_negative() {
		let x: f64 = f64::MAX;
		let y: f64 = -2.0;
		let result = SafeMul::wrapping_mul(&x, &y);
		assert!(result.is_finite());
		assert!(result < 0.0);
		assert_eq!(result, -(f64::MAX / 2.0));
	}
}
