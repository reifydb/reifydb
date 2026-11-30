// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

macro_rules! signed {
        ($($t:ty => $mod:ident),*) => {
            $(
                mod $mod {
                    use super::super::SafeDiv;

                    #[test]
                    fn checked_div_happy() {
                        let x: $t = 20;
                        let y: $t = 2;
                        assert_eq!(SafeDiv::checked_div(&x, &y), Some(10));
                    }

                    #[test]
                    fn checked_div_unhappy() {
                        let x: $t = 10;
                        let y: $t = 0;
                        assert_eq!(SafeDiv::checked_div(&x, &y), None);
                    }

                    #[test]
                    fn saturating_div_happy() {
                        let x: $t = 20;
                        let y: $t = 2;
                        assert_eq!(SafeDiv::saturating_div(&x, &y), 10);
                    }

                    #[test]
                    fn saturating_div_unhappy() {
                        let x: $t = 10;
                        let y: $t = 0;

                        let result = SafeDiv::saturating_div(&x, &y);
                        assert_eq!(result, 0);
                    }

                    #[test]
                    fn saturating_div_negative() {
                        let x: $t = -10;
                        let y: $t = 0;

                        let result = SafeDiv::saturating_div(&x, &y);
                        assert_eq!(result, 0);
                    }

                    #[test]
                    fn wrapping_div_happy() {
                        let x: $t = 20;
                        let y: $t = 2;
                        assert_eq!(SafeDiv::wrapping_div(&x, &y), 10);
                    }

                    #[test]
                    fn wrapping_div_unhappy() {
                        let x: $t = <$t>::MIN;
                        let y: $t = -1;

                        let result = SafeDiv::wrapping_div(&x, &y);
                        assert_eq!(result, <$t>::MIN);
                    }

                    #[test]
                    fn div_small_by_large() {
                        let x: $t = 5;
                        let y: $t = <$t>::MAX;

                        assert_eq!(SafeDiv::checked_div(&x, &y), Some(0));
                        assert_eq!(SafeDiv::saturating_div(&x, &y), 0);
                        assert_eq!(SafeDiv::wrapping_div(&x, &y), 0);
                    }
                }
            )*
        };
    }

macro_rules! unsigned {
        ($($t:ty => $mod:ident),*) => {
            $(
                mod $mod {
                    use super::super::SafeDiv;

                    #[test]
                    fn checked_div_happy() {
                        let x: $t = 20;
                        let y: $t = 2;
                        assert_eq!(SafeDiv::checked_div(&x, &y), Some(10));
                    }

                    #[test]
                    fn checked_div_unhappy() {
                        let x: $t = 10;
                        let y: $t = 0;
                        assert_eq!(SafeDiv::checked_div(&x, &y), None);
                    }

                    #[test]
                    fn saturating_div_happy() {
                        let x: $t = 20;
                        let y: $t = 2;
                        assert_eq!(SafeDiv::saturating_div(&x, &y), 10);
                    }

                    #[test]
                    fn saturating_div_unhappy() {
                        let x: $t = 10;
                        let y: $t = 0;

                        let result = SafeDiv::saturating_div(&x, &y);
                        assert_eq!(result, 0);
                    }

                    #[test]
                    fn wrapping_div_happy() {
                        let x: $t = 20;
                        let y: $t = 2;
                        assert_eq!(SafeDiv::wrapping_div(&x, &y), 10);
                    }

                    #[test]
                    fn wrapping_div_unhappy() {
                        let x: $t = 10;
                        let y: $t = 0;
                        let result = SafeDiv::wrapping_div(&x, &y);
                        assert_eq!(result, 0);
                    }

                    #[test]
                    fn div_small_by_large() {
                        let x: $t = 5;
                        let y: $t = <$t>::MAX;

                        assert_eq!(SafeDiv::checked_div(&x, &y), Some(0));
                        assert_eq!(SafeDiv::saturating_div(&x, &y), 0);
                        assert_eq!(SafeDiv::wrapping_div(&x, &y), 0);
                    }
                }
            )*
        };
    }

signed!(
    i8 => i8,
    i16 => i16,
    i32 => i32,
    i64 => i64,
    i128 => i128
);

unsigned!(
    u8 => u8,
    u16 => u16,
    u32 => u32,
    u64 => u64,
    u128 => u128
);

mod f32 {
	use super::super::SafeDiv;

	#[test]
	fn checked_div_happy() {
		let x: f32 = 20.0;
		let y: f32 = 2.0;
		assert_eq!(SafeDiv::checked_div(&x, &y), Some(10.0));
	}

	#[test]
	fn checked_div_unhappy() {
		let x: f32 = f32::MAX;
		let y: f32 = 0.1;
		assert_eq!(SafeDiv::checked_div(&x, &y), None);
	}

	#[test]
	fn saturating_div_happy() {
		let x: f32 = 20.0;
		let y: f32 = 2.0;
		assert_eq!(SafeDiv::saturating_div(&x, &y), 10.0);
	}

	#[test]
	fn saturating_div_unhappy() {
		let x: f32 = f32::MAX;
		let y: f32 = 0.1;
		assert_eq!(SafeDiv::saturating_div(&x, &y), f32::MAX);
	}

	#[test]
	fn wrapping_div_happy() {
		let x: f32 = 20.0;
		let y: f32 = 2.0;
		assert_eq!(SafeDiv::wrapping_div(&x, &y), 10.0);
	}

	#[test]
	fn wrapping_div_unhappy() {
		let x: f32 = f32::MAX;
		let y: f32 = 0.1;
		let result = SafeDiv::wrapping_div(&x, &y);
		assert!(result.is_finite());
		assert_eq!(result, 0.0);
	}

	#[test]
	fn wrapping_div_negative() {
		let x: f32 = f32::MAX;
		let y: f32 = -0.1;
		let result = SafeDiv::wrapping_div(&x, &y);
		assert!(result.is_finite());
		assert_eq!(result, 0.0);
	}
}

mod f64 {
	use super::super::SafeDiv;

	#[test]
	fn checked_div_happy() {
		let x: f64 = 20.0;
		let y: f64 = 2.0;
		assert_eq!(SafeDiv::checked_div(&x, &y), Some(10.0));
	}

	#[test]
	fn checked_div_unhappy() {
		let x: f64 = f64::MAX;
		let y: f64 = 0.1;
		assert_eq!(SafeDiv::checked_div(&x, &y), None);
	}

	#[test]
	fn saturating_div_happy() {
		let x: f64 = 20.0;
		let y: f64 = 2.0;
		assert_eq!(SafeDiv::saturating_div(&x, &y), 10.0);
	}

	#[test]
	fn saturating_div_unhappy() {
		let x: f64 = f64::MAX;
		let y: f64 = 0.1;
		assert_eq!(SafeDiv::saturating_div(&x, &y), f64::MAX);
	}

	#[test]
	fn wrapping_div_happy() {
		let x: f64 = 20.0;
		let y: f64 = 2.0;
		assert_eq!(SafeDiv::wrapping_div(&x, &y), 10.0);
	}

	#[test]
	fn wrapping_div_unhappy() {
		let x: f64 = f64::MAX;
		let y: f64 = 0.1;
		let result = SafeDiv::wrapping_div(&x, &y);
		assert!(result.is_finite());
		assert_eq!(result, 0.0);
	}

	#[test]
	fn wrapping_div_negative() {
		let x: f64 = f64::MAX;
		let y: f64 = -0.1;
		let result = SafeDiv::wrapping_div(&x, &y);
		assert!(result.is_finite());
		assert_eq!(result, 0.0);
	}
}
