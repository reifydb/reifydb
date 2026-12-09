// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt;

pub enum CreateEphemeralSubscriptionError<E> {
	Execute(E),
}

impl<E: fmt::Display> fmt::Display for CreateEphemeralSubscriptionError<E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			CreateEphemeralSubscriptionError::Execute(e) => write!(f, "{}", e),
		}
	}
}

impl<E: fmt::Debug> fmt::Debug for CreateEphemeralSubscriptionError<E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			CreateEphemeralSubscriptionError::Execute(e) => f.debug_tuple("Execute").field(e).finish(),
		}
	}
}
