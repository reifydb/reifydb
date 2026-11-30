// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[inline]
pub fn is_equal(l: bool, r: bool) -> bool {
	l == r
}

#[inline]
pub fn is_not_equal(l: bool, r: bool) -> bool {
	l != r
}

#[inline]
pub fn is_greater_than(l: bool, r: bool) -> bool {
	l & !r
}

#[inline]
pub fn is_greater_than_equal(l: bool, r: bool) -> bool {
	l >= r
}

#[inline]
pub fn is_less_than(l: bool, r: bool) -> bool {
	!l & r
}

#[inline]
pub fn is_less_than_equal(l: bool, r: bool) -> bool {
	l <= r
}

#[cfg(test)]
pub mod tests;
