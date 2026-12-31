// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt;

use reifydb_value::value::datetime::DateTime;

use crate::common::CommitVersion;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Floor {
	Version(CommitVersion),
	Instant(DateTime),
}

impl Floor {
	pub fn monotonic_key(&self) -> u64 {
		match self {
			Floor::Version(version) => version.0,
			Floor::Instant(instant) => instant.to_order(),
		}
	}

	pub fn version(&self) -> Option<CommitVersion> {
		match self {
			Floor::Version(version) => Some(*version),
			Floor::Instant(_) => None,
		}
	}

	pub fn instant(&self) -> Option<DateTime> {
		match self {
			Floor::Instant(instant) => Some(*instant),
			Floor::Version(_) => None,
		}
	}

	pub fn is_same_domain(&self, other: &Self) -> bool {
		matches!((self, other), (Self::Version(_), Self::Version(_)) | (Self::Instant(_), Self::Instant(_)))
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstantFloor(pub DateTime);

impl InstantFloor {
	pub fn instant(&self) -> DateTime {
		self.0
	}

	pub fn raw(&self) -> u64 {
		self.0.to_order()
	}
}

impl fmt::Display for Floor {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Floor::Version(version) => write!(f, "v{}", version.0),
			Floor::Instant(instant) => write!(f, "{instant}"),
		}
	}
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum FloorTerm {
	RowExpiry,

	QueryDoneUntil,

	LeaseMin,

	ConsumerPosition,

	SubscriptionPosition,

	Horizon,
}

impl FloorTerm {
	pub fn protects(&self) -> &'static str {
		match self {
			FloorTerm::RowExpiry => "rows younger than their declared ttl",
			FloorTerm::QueryDoneUntil => "an in-flight query reading at its snapshot version",
			FloorTerm::LeaseMin => "a held operator-state lease",
			FloorTerm::ConsumerPosition => "a live flow that has not yet consumed the version",
			FloorTerm::SubscriptionPosition => "a live subscription that has not yet read the version",
			FloorTerm::Horizon => "epoch samples still needed to resolve the longest declared ttl",
		}
	}

	pub fn is_clock_driven(&self) -> bool {
		match self {
			FloorTerm::RowExpiry => true,
			FloorTerm::QueryDoneUntil
			| FloorTerm::LeaseMin
			| FloorTerm::ConsumerPosition
			| FloorTerm::SubscriptionPosition
			| FloorTerm::Horizon => false,
		}
	}

	pub fn all() -> &'static [Self] {
		&[
			FloorTerm::RowExpiry,
			FloorTerm::QueryDoneUntil,
			FloorTerm::LeaseMin,
			FloorTerm::ConsumerPosition,
			FloorTerm::SubscriptionPosition,
			FloorTerm::Horizon,
		]
	}

	pub fn index(&self) -> usize {
		Self::all().iter().position(|term| term == self).expect("every term is listed in FloorTerm::all")
	}

	pub fn from_index(index: usize) -> Option<Self> {
		Self::all().get(index).copied()
	}
}

impl fmt::Display for FloorTerm {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			FloorTerm::RowExpiry => write!(f, "row-expiry"),
			FloorTerm::QueryDoneUntil => write!(f, "query-done-until"),
			FloorTerm::LeaseMin => write!(f, "lease-min"),
			FloorTerm::ConsumerPosition => write!(f, "consumer-position"),
			FloorTerm::SubscriptionPosition => write!(f, "subscription-position"),
			FloorTerm::Horizon => write!(f, "horizon"),
		}
	}
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum LifecycleClass {
	RowTtl,

	BufferHistoricalGc,

	PersistentFlush,

	QueueLeaseTimeout,

	QueueDoneTtl,

	EpochLog,

	CommitMerge,

	DroppedStorage,

	CatalogTrim,
}

impl LifecycleClass {
	pub fn all() -> &'static [Self] {
		&[
			LifecycleClass::RowTtl,
			LifecycleClass::BufferHistoricalGc,
			LifecycleClass::PersistentFlush,
			LifecycleClass::QueueLeaseTimeout,
			LifecycleClass::QueueDoneTtl,
			LifecycleClass::EpochLog,
			LifecycleClass::CommitMerge,
			LifecycleClass::DroppedStorage,
			LifecycleClass::CatalogTrim,
		]
	}

	pub fn name(&self) -> &'static str {
		match self {
			LifecycleClass::RowTtl => "row-ttl-silent",
			LifecycleClass::BufferHistoricalGc => "buffer-historical-gc",
			LifecycleClass::PersistentFlush => "persistent-flush",
			LifecycleClass::QueueLeaseTimeout => "queue-lease-timeout",
			LifecycleClass::QueueDoneTtl => "queue-done-ttl",
			LifecycleClass::EpochLog => "epoch-log",
			LifecycleClass::CommitMerge => "commit-merge",
			LifecycleClass::DroppedStorage => "dropped-storage",
			LifecycleClass::CatalogTrim => "catalog-trim",
		}
	}

	pub fn reclaims_versioned_data(&self) -> bool {
		match self {
			LifecycleClass::RowTtl
			| LifecycleClass::BufferHistoricalGc
			| LifecycleClass::PersistentFlush
			| LifecycleClass::EpochLog
			| LifecycleClass::QueueDoneTtl
			| LifecycleClass::DroppedStorage
			| LifecycleClass::CatalogTrim => true,
			LifecycleClass::QueueLeaseTimeout | LifecycleClass::CommitMerge => false,
		}
	}

	pub fn floor_terms(&self) -> &'static [FloorTerm] {
		match self {
			LifecycleClass::RowTtl => &[FloorTerm::RowExpiry],
			LifecycleClass::BufferHistoricalGc => {
				&[FloorTerm::QueryDoneUntil, FloorTerm::LeaseMin, FloorTerm::ConsumerPosition]
			}
			LifecycleClass::PersistentFlush | LifecycleClass::CatalogTrim => {
				&[FloorTerm::QueryDoneUntil, FloorTerm::LeaseMin, FloorTerm::ConsumerPosition]
			}
			LifecycleClass::DroppedStorage => &[
				FloorTerm::QueryDoneUntil,
				FloorTerm::LeaseMin,
				FloorTerm::ConsumerPosition,
				FloorTerm::SubscriptionPosition,
			],
			LifecycleClass::QueueLeaseTimeout | LifecycleClass::CommitMerge => &[],
			LifecycleClass::QueueDoneTtl => &[FloorTerm::RowExpiry],
			LifecycleClass::EpochLog => &[FloorTerm::Horizon],
		}
	}

	pub fn constrained_by(&self, term: FloorTerm) -> bool {
		self.floor_terms().contains(&term)
	}
}

impl fmt::Display for LifecycleClass {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "{}", self.name())
	}
}

#[cfg(test)]
mod tests;
