// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

macro_rules! define_tests {
        ($($t:ty => $mod:ident),*) => {
            $(
                mod $mod {
                    use super::super::SafeSub;

                    #[test]
                    fn checked_sub_happy() {
                        let x: $t = 20;
                        let y: $t = 10;
                        assert_eq!(SafeSub::checked_sub(&x, &y), Some(10));
                    }

                    #[test]
                    fn checked_sub_unhappy() {
                        let x: $t = <$t>::MIN;
                        let y: $t = 1;
                        assert_eq!(SafeSub::checked_sub(&x, &y), None);
                    }

                    #[test]
                    fn saturating_sub_happy() {
                        let x: $t = 20;
                        let y: $t = 10;
                        assert_eq!(SafeSub::saturating_sub(&x, &y), 10);
                    }

                    #[test]
                    fn saturating_sub_unhappy() {
                        let x: $t = <$t>::MIN;
                        let y: $t = 1;
                        assert_eq!(SafeSub::saturating_sub(&x, &y), <$t>::MIN);
                    }

                    #[test]
                    fn wrapping_sub_happy() {
                        let x: $t = 20;
                        let y: $t = 10;
                        assert_eq!(SafeSub::wrapping_sub(&x, &y), 10);
                    }

                    #[test]
                    fn wrapping_sub_unhappy() {
                        let x: $t = <$t>::MIN;
                        let y: $t = 1;
                        assert_eq!(SafeSub::wrapping_sub(&x, &y), <$t>::MAX);
                    }
                }
            )*
        };
    }

define_tests!(
    i8 => i8_tests,
    i16 => i16_tests,
    i32 => i32_tests,
    i64 => i64_tests,
    i128 => i128_tests,
    u8 => u8_tests,
    u16 => u16_tests,
    u32 => u32_tests,
    u64 => u64_tests,
    u128 => u128_tests
);
