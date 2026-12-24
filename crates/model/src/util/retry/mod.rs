// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error, fmt,
	panic::{AssertUnwindSafe, catch_unwind},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryError<E> {
	Error(E),

	Panic(String),
}

impl<E: fmt::Display> fmt::Display for RetryError<E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			RetryError::Error(e) => write!(f, "{}", e),
			RetryError::Panic(msg) => write!(f, "panic: {}", msg),
		}
	}
}

impl<E: fmt::Display + fmt::Debug> error::Error for RetryError<E> {}

impl<E> From<E> for RetryError<E> {
	fn from(err: E) -> Self {
		RetryError::Error(err)
	}
}

pub fn retry<R, E>(retries: usize, f: impl Fn() -> Result<R, E>) -> Result<R, RetryError<E>> {
	let mut retries_left = retries;
	loop {
		match catch_unwind(AssertUnwindSafe(&f)) {
			Ok(Ok(r)) => return Ok(r),
			Ok(Err(err)) => {
				if retries_left > 0 {
					retries_left -= 1;
				} else {
					return Err(RetryError::Error(err));
				}
			}
			Err(panic) => {
				let msg = if let Some(s) = panic.downcast_ref::<String>() {
					s.clone()
				} else if let Some(s) = panic.downcast_ref::<&str>() {
					s.to_string()
				} else {
					"Unknown panic".to_string()
				};

				if retries_left > 0 {
					retries_left -= 1;
				} else {
					return Err(RetryError::Panic(msg));
				}
			}
		}
	}
}

#[cfg(test)]
pub mod tests;
