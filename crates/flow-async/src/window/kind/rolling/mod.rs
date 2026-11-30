// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

use crate::operator::state::seal::rule::SealRule;

pub struct RollingOverTime {
	size: Duration,
	lag: Duration,
}

impl RollingOverTime {
	pub fn new(size: Duration, lag: Duration) -> Self {
		Self {
			size,
			lag,
		}
	}

	pub fn span(&self) -> Duration {
		self.size.saturating_add(self.lag)
	}

	pub fn seal_rule(&self, drop_span: Duration) -> SealRule {
		SealRule::rolling(self.span(), drop_span)
	}
}

#[cfg(test)]
mod tests;
