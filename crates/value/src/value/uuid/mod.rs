// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Ordering,
	fmt,
	fmt::{Display, Formatter},
	ops::Deref,
};

use ::uuid::{Builder, Uuid as StdUuid};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
	clock::{ClockNow, RandomBytes},
	reifydb_assertions,
};

pub mod parse;

#[repr(transparent)]
#[derive(Debug, Copy, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct Uuid4(pub StdUuid);

#[cfg(feature = "host")]
impl Uuid4 {
	pub fn generate() -> Self {
		Uuid4(StdUuid::new_v4())
	}
}

impl Default for Uuid4 {
	fn default() -> Self {
		Self(Uuid::nil())
	}
}

impl Deref for Uuid4 {
	type Target = StdUuid;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialOrd for Uuid4 {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for Uuid4 {
	fn cmp(&self, other: &Self) -> Ordering {
		self.0.as_bytes().cmp(other.0.as_bytes())
	}
}

impl From<StdUuid> for Uuid4 {
	fn from(uuid: StdUuid) -> Self {
		reifydb_assertions! {
			assert!(uuid.get_version_num() == 4 || uuid.get_version_num() == 0);
		}
		Uuid4(uuid)
	}
}

impl From<Uuid4> for StdUuid {
	fn from(uuid4: Uuid4) -> Self {
		uuid4.0
	}
}

impl Display for Uuid4 {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		write!(f, "{}", self.0)
	}
}

#[repr(transparent)]
#[derive(Debug, Copy, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct Uuid7(pub StdUuid);

impl Default for Uuid7 {
	fn default() -> Self {
		Self(Uuid::nil())
	}
}

impl Uuid7 {
	pub fn generate<C: ClockNow, R: RandomBytes>(clock: &C, rng: &R) -> Self {
		let millis =
			u64::try_from(clock.now().to_millis()).expect("system clock is never before the Unix epoch");
		let random_bytes = rng.bytes_10();
		Uuid7(Builder::from_unix_timestamp_millis(millis, &random_bytes).into_uuid())
	}
}

impl Deref for Uuid7 {
	type Target = StdUuid;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialOrd for Uuid7 {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for Uuid7 {
	fn cmp(&self, other: &Self) -> Ordering {
		self.0.as_bytes().cmp(other.0.as_bytes())
	}
}

impl From<StdUuid> for Uuid7 {
	fn from(uuid: StdUuid) -> Self {
		reifydb_assertions! {
			assert!(uuid.get_version_num() == 7 || uuid.get_version_num() == 0);
		}
		Uuid7(uuid)
	}
}

impl From<Uuid7> for StdUuid {
	fn from(uuid7: Uuid7) -> Self {
		uuid7.0
	}
}

impl Display for Uuid7 {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		write!(f, "{}", self.0)
	}
}

#[cfg(test)]
#[allow(clippy::approx_constant)]
pub mod tests;
