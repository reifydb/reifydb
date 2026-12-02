// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB


#![cfg_attr(rustfmt, rustfmt_skip)]



use crate::value::number::promote::Promote;

use crate::value::decimal::Decimal;

impl Promote<Decimal> for Decimal {
    type Output = Decimal;

    fn checked_promote(&self, r: &Decimal) -> Option<(Self::Output, Self::Output)> {
        Some((self.clone(), r.clone()))
    }

    fn saturating_promote(&self, r: &Decimal) -> (Self::Output, Self::Output) {
        (self.clone(), r.clone())
    }

    fn wrapping_promote(&self, r: &Decimal) -> (Self::Output, Self::Output) {
        (self.clone(), r.clone())
    }
}

impl Promote<Decimal> for f32 {
    type Output = Decimal;
    
    fn checked_promote(&self, r: &Decimal) -> Option<(Self::Output, Self::Output)> {
        if self.is_finite() {
            Some((Decimal::from(*self), r.clone()))
        } else {
            None
        }
    }
    
    fn saturating_promote(&self, r: &Decimal) -> (Self::Output, Self::Output) {
        let l_as_decimal = if self.is_finite() {
            Decimal::from(*self)
        } else {
            Decimal::zero()
        };
        (l_as_decimal, r.clone())
    }
    
    fn wrapping_promote(&self, r: &Decimal) -> (Self::Output, Self::Output) {
        let l_as_decimal = if self.is_finite() {
            Decimal::from(*self)
        } else {
            Decimal::zero()
        };
        (l_as_decimal, r.clone())
    }
}

impl Promote<f32> for Decimal {
    type Output = Decimal;
    
    fn checked_promote(&self, r: &f32) -> Option<(Self::Output, Self::Output)> {
        if r.is_finite() {
            Some((self.clone(), Decimal::from(*r)))
        } else {
            None
        }
    }
    
    fn saturating_promote(&self, r: &f32) -> (Self::Output, Self::Output) {
        let r_as_decimal = if r.is_finite() {
            Decimal::from(*r)
        } else {
            Decimal::zero()
        };
        (self.clone(), r_as_decimal)
    }
    
    fn wrapping_promote(&self, r: &f32) -> (Self::Output, Self::Output) {
        let r_as_decimal = if r.is_finite() {
            Decimal::from(*r)
        } else {
            Decimal::zero()
        };
        (self.clone(), r_as_decimal)
    }
}


impl Promote<Decimal> for f64 {
    type Output = Decimal;
    
    fn checked_promote(&self, r: &Decimal) -> Option<(Self::Output, Self::Output)> {
        if self.is_finite() {
            let l_as_decimal = Decimal::from(*self);
            Some((l_as_decimal, r.clone()))
        } else {
            None
        }
    }
    
    fn saturating_promote(&self, r: &Decimal) -> (Self::Output, Self::Output) {
        let l_as_decimal = if self.is_finite() {
            Decimal::from(*self)
        } else {
            Decimal::zero()
        };
        (l_as_decimal, r.clone())
    }
    
    fn wrapping_promote(&self, r: &Decimal) -> (Self::Output, Self::Output) {
        let l_as_decimal = if self.is_finite() {
            Decimal::from(*self)
        } else {
            Decimal::zero()
        };
        (l_as_decimal, r.clone())
    }
}

impl Promote<f64> for Decimal {
    type Output = Decimal;
    
    fn checked_promote(&self, r: &f64) -> Option<(Self::Output, Self::Output)> {
        if r.is_finite() {
            let r_as_decimal = Decimal::from(*r);
            Some((self.clone(), r_as_decimal))
        } else {
            None
        }
    }
    
    fn saturating_promote(&self, r: &f64) -> (Self::Output, Self::Output) {
        let r_as_decimal = if r.is_finite() {
            Decimal::from(*r)
        } else {
            Decimal::zero()
        };
        (self.clone(), r_as_decimal)
    }
    
    fn wrapping_promote(&self, r: &f64) -> (Self::Output, Self::Output) {
        let r_as_decimal = if r.is_finite() {
            Decimal::from(*r)
        } else {
            Decimal::zero()
        };
        (self.clone(), r_as_decimal)
    }
}


macro_rules! impl_promote_int_to_decimal {
    ($($t:ty),*) => {
        $(
            impl Promote<Decimal> for $t {
                type Output = Decimal;
                
                fn checked_promote(&self, r: &Decimal) -> Option<(Self::Output, Self::Output)> {
                    Some((Decimal::from(*self), r.clone()))
                }
                
                fn saturating_promote(&self, r: &Decimal) -> (Self::Output, Self::Output) {
                    (Decimal::from(*self), r.clone())
                }
                
                fn wrapping_promote(&self, r: &Decimal) -> (Self::Output, Self::Output) {
                    (Decimal::from(*self), r.clone())
                }
            }
            
            impl Promote<$t> for Decimal {
                type Output = Decimal;
                
                fn checked_promote(&self, r: &$t) -> Option<(Self::Output, Self::Output)> {
                    Some((self.clone(), Decimal::from(*r)))
                }
                
                fn saturating_promote(&self, r: &$t) -> (Self::Output, Self::Output) {
                    (self.clone(), Decimal::from(*r))
                }
                
                fn wrapping_promote(&self, r: &$t) -> (Self::Output, Self::Output) {
                    (self.clone(), Decimal::from(*r))
                }
            }
        )*
    }
}

impl_promote_int_to_decimal!(i8, i16, i32, i64, i128, u8, u16, u32, u64, u128);
