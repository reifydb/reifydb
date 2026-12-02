// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB


#![cfg_attr(rustfmt, rustfmt_skip)]

use std::cmp::Ordering;

use crate::value::is::IsNumber;

pub trait Promote<R> where Self: IsNumber, R: IsNumber {
    type Output: IsNumber;
    fn checked_promote(&self, r: &R) -> Option<(Self::Output, Self::Output)>;
    fn saturating_promote(&self, r: &R) -> (Self::Output, Self::Output);
    fn wrapping_promote(&self, r: &R) -> (Self::Output, Self::Output);

    fn compare(&self, r: &R) -> Option<Ordering> {
        self.checked_promote(r).and_then(|(l, r)| l.partial_cmp(&r))
    }
}

mod decimal;
mod float;
mod integer;
