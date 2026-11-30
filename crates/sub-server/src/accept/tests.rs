// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::io::Error;

use libc::ECONNABORTED;

use super::*;

#[test]
fn detects_fd_exhaustion_errors() {
	assert!(is_fd_exhausted(&Error::from_raw_os_error(EMFILE)));
	assert!(is_fd_exhausted(&Error::from_raw_os_error(ENFILE)));
}

#[test]
fn ignores_other_errors() {
	assert!(!is_fd_exhausted(&Error::from_raw_os_error(ECONNABORTED)));

	assert!(!is_fd_exhausted(&Error::other("boom")));
}
