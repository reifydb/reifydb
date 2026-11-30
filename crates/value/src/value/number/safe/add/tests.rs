// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

macro_rules! define_tests {
        ($($t:ty => $mod:ident),*) => {
            $(
                mod $mod {
                    use super::super::SafeAdd;

                    #[test]
                    fn checked_add_happy() {
                        let x: $t = 10;
                        let y: $t = 20;
                        assert_eq!(SafeAdd::checked_add(&x, &y), Some(30));
                    }

                    #[test]
                    fn checked_add_unhappy() {
                        let x: $t = <$t>::MAX;
                        let y: $t = 1;
                        assert_eq!(SafeAdd::checked_add(&x, &y), None);
                    }

                    #[test]
                    fn saturating_add_happy() {
                        let x: $t = 10;
                        let y: $t = 20;
                        assert_eq!(SafeAdd::saturating_add(&x, &y), 30);
                    }

                    #[test]
                    fn saturating_add_unhappy() {
                        let x: $t = <$t>::MAX;
                        let y: $t = 1;
                        assert_eq!(SafeAdd::saturating_add(&x, &y), <$t>::MAX);
                    }

                    #[test]
                    fn wrapping_add_happy() {
                        let x: $t = 10;
                        let y: $t = 20;
                        assert_eq!(SafeAdd::wrapping_add(&x, &y), 30);
                    }

                    #[test]
                    fn wrapping_add_unhappy() {
                        let x: $t = <$t>::MAX;
                        let y: $t = 1;
                        assert_eq!(SafeAdd::wrapping_add(&x, &y), <$t>::MIN);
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
