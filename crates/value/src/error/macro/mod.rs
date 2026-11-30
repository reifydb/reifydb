// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[macro_export]
macro_rules! error {
	($diagnostic:expr) => {
		$crate::error::ValueError(Box::new($diagnostic))
	};
	($diagnostic:expr, $fragment:expr) => {{
		let mut diag = $diagnostic;
		diag.with_fragment($fragment.into());
		$crate::error::ValueError(Box::new(diag))
	}};
}

#[macro_export]
macro_rules! return_error {
	($diagnostic:expr) => {
		return Err($crate::error::ValueError(Box::new($diagnostic)))
	};
	($diagnostic:expr, $fragment:expr) => {{
		let mut diag = $diagnostic;
		diag.with_fragment($fragment.into());
		return Err($crate::error::ValueError(Box::new(diag)));
	}};
}

#[macro_export]
macro_rules! err {
	($diagnostic:expr) => {
		Err($crate::error::ValueError(Box::new($diagnostic)))
	};
	($diagnostic:expr, $fragment:expr) => {{
		let mut diag = $diagnostic;
		diag.with_fragment($fragment.into());
		Err($crate::error::ValueError(Box::new(diag)))
	}};
}

#[cfg(test)]
pub mod tests;
