// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::wal::lsn::Lsn;
use reifydb_model::{common::CommitVersion, interface::catalog::id::object::ViewId};
use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	fragment::Fragment,
};

use crate::dictionary::error::DictionaryError;

#[derive(Debug, thiserror::Error)]
pub enum TransactionError {
	#[error("Transaction conflict detected")]
	Conflict,

	#[error("Transaction rolled back and cannot be committed")]
	RolledBack,

	#[error("Transaction contains too many writes and exceeds size limits")]
	TooLarge,

	#[error("Transaction open too long - conflict history has been evicted")]
	TooOld,

	#[error("Transaction was already committed")]
	AlreadyCommitted,

	#[error("Transaction was already rolled back")]
	AlreadyRolledBack,

	#[error("Key '{key}' is not in the transaction's declared key scope")]
	KeyOutOfScope {
		key: String,
	},

	#[error("Transaction was poisoned by a prior error")]
	Poisoned {
		cause: Box<Diagnostic>,
	},

	#[error("Snapshot version {} evicted by GC; cutoff is {}", version.0, cutoff.0)]
	SnapshotVersionEvicted {
		version: CommitVersion,
		cutoff: CommitVersion,
	},

	#[error("Consumer overtaken: batch at version {} needs history below the reclaim cutoff {}", version.0, cutoff.0)]
	ConsumerOvertaken {
		version: CommitVersion,
		cutoff: CommitVersion,
	},

	#[error("Database is shutting down; new transactions are rejected")]
	ShuttingDown,

	#[error("View '{view}' cannot be read: this transaction holds unprocessed changes to upstream {upstream:?}")]
	ViewPendingUpstreamChanges {
		view: String,
		upstream: Vec<String>,
		fragment: Fragment,
	},

	#[error("Commit of {bytes} bytes exceeds the commit log record limit of {limit} bytes")]
	CommitTooLarge {
		bytes: u64,
		limit: u64,
	},

	#[error("Commit log no longer holds lsn {}; it starts at lsn {}", requested.as_u64(), oldest.as_u64())]
	CommitLogPurged {
		requested: Lsn,
		oldest: Lsn,
	},

	#[error("Marker holds {count} t0s; the limit is {limit}")]
	MarkerTooLarge {
		count: usize,
		limit: usize,
	},

	#[error("A marker is already attached to this transaction")]
	MarkerAlreadyAttached,

	#[error("Markers for view {view} are already attached to this transaction")]
	ViewMarkersAlreadyAttached {
		view: ViewId,
	},

	#[error("Watermark key {key} cannot be decoded")]
	WatermarkKeyUndecodable {
		key: String,
	},

	#[error("Watermark value holds {actual} bytes, expected {expected}")]
	WatermarkValueWidth {
		expected: usize,
		actual: usize,
	},

	#[error("Hook name '{name}' is not valid")]
	HookNameInvalid {
		name: String,
	},

	#[error(transparent)]
	Dictionary(#[from] DictionaryError),
}

impl TransactionError {
	pub const COMMIT_LOG_PURGED: &'static str = "TXN_023";
	pub const COMMIT_TOO_LARGE: &'static str = "TXN_017";
	pub const CONSUMER_OVERTAKEN: &'static str = "TXN_016";
	pub const SHUTTING_DOWN: &'static str = "TXN_014";
	pub const SNAPSHOT_EVICTED: &'static str = "TXN_012";

	pub fn is_commit_log_purged(error: &ValueError) -> bool {
		error.0.code == Self::COMMIT_LOG_PURGED
	}

	pub fn is_commit_too_large(error: &ValueError) -> bool {
		error.0.code == Self::COMMIT_TOO_LARGE
	}

	pub fn is_consumer_overtaken(error: &ValueError) -> bool {
		error.0.code == Self::CONSUMER_OVERTAKEN
	}

	pub fn is_snapshot_evicted(error: &ValueError) -> bool {
		error.0.code == Self::SNAPSHOT_EVICTED
	}

	pub fn is_shutting_down(error: &ValueError) -> bool {
		error.0.code == Self::SHUTTING_DOWN
	}
}

impl IntoDiagnostic for TransactionError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			TransactionError::Conflict => Diagnostic {
				code: "TXN_001".to_string(),
				rql: None,
				message: "Transaction conflict detected - another transaction modified the same data".to_string(),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Retry the transaction".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::RolledBack => Diagnostic {
				code: "TXN_002".to_string(),
				rql: None,
				message: "Transaction rolled back and cannot be committed".to_string(),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Start a new transaction".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::TooLarge => Diagnostic {
				code: "TXN_003".to_string(),
				rql: None,
				message: "Transaction contains too many writes and exceeds size limits".to_string(),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Split the transaction into smaller batches".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::TooOld => Diagnostic {
				code: "TXN_004".to_string(),
				rql: None,
				message: "Transaction open too long - the conflict history for this read snapshot has been evicted".to_string(),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Start a new transaction".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::AlreadyCommitted => Diagnostic {
				code: "TXN_008".to_string(),
				rql: None,
				message: "Transaction was already committed".to_string(),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Cannot use a transaction after it has been committed".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::AlreadyRolledBack => Diagnostic {
				code: "TXN_009".to_string(),
				rql: None,
				message: "Transaction was already rolled back".to_string(),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Cannot use a transaction after it has been rolled back".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::KeyOutOfScope { key } => Diagnostic {
				code: "TXN_010".to_string(),
				rql: None,
				message: format!("Key '{}' is not in the transaction's declared key scope", key),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some(
					"Declare the key when beginning the transaction or use a different transaction scope"
						.to_string(),
				),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::Poisoned { cause } => Diagnostic {
				code: "TXN_011".to_string(),
				rql: None,
				message: "Transaction was poisoned by a prior error".to_string(),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("A previous statement failed, invalidating this transaction. Start a new transaction.".to_string()),
				notes: vec![],
				cause: Some(cause),
				operator_chain: None,
			},

			TransactionError::SnapshotVersionEvicted { version, cutoff } => Diagnostic {
				code: TransactionError::SNAPSHOT_EVICTED.to_string(),
				rql: None,
				message: format!(
					"Snapshot version {} evicted by historical GC; current cutoff is {}",
					version.0, cutoff.0
				),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some(
					"Acquire the hydration lease against a more recent version, or subscribe without `hydrate`."
						.to_string(),
				),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::ConsumerOvertaken { version, cutoff } => Diagnostic {
				code: TransactionError::CONSUMER_OVERTAKEN.to_string(),
				rql: None,
				message: format!(
					"Consumer overtaken: batch at version {} needs history below the reclaim cutoff {}",
					version.0, cutoff.0
				),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("The consumer lagged past kept MVCC history and must resync from a \
					    fresh snapshot instead of resuming its position"
					.to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::ShuttingDown => Diagnostic {
				code: TransactionError::SHUTTING_DOWN.to_string(),
				rql: None,
				message: "Database is shutting down; new transactions are rejected".to_string(),
				column: None,
				fragment: Fragment::None,
				label: Some("shutdown in progress".to_string()),
				help: Some("Retry once the instance has finished shutting down or restarted".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::ViewPendingUpstreamChanges { view, upstream, fragment } => {
				let message = format!(
					"Deferred view '{}' cannot be read in this transaction: it is derived from {}, which this transaction has modified; the view is updated asynchronously after commit, so a read now would return stale contents",
					view,
					upstream.join(", ")
				);
				let help = "Deferred views update asynchronously after commit; read the view's sources directly, or consume the view through a subscription";
				Diagnostic {
					code: "TXN_015".to_string(),
					rql: None,
					message,
					column: None,
					fragment,
					label: Some("view read after upstream write".to_string()),
					help: Some(help.to_string()),
					notes: vec![],
					cause: None,
					operator_chain: None,
				}
			}

			TransactionError::CommitTooLarge { bytes, limit } => Diagnostic {
				code: "TXN_017".to_string(),
				rql: None,
				message: format!(
					"Commit of {} bytes exceeds the commit log record limit of {} bytes",
					bytes, limit
				),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Split the transaction into smaller batches".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::CommitLogPurged {
				requested,
				oldest,
			} => Diagnostic {
				code: TransactionError::COMMIT_LOG_PURGED.to_string(),
				rql: None,
				message: format!(
					"Commit log no longer holds lsn {}; it starts at lsn {}",
					requested.as_u64(),
					oldest.as_u64()
				),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("The reader fell behind what the log keeps; its subscribers must resubscribe".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::MarkerTooLarge {
				count,
				limit,
			} => Diagnostic {
				code: "TXN_024".to_string(),
				rql: None,
				message: format!("Marker holds {} t0s; the limit is {}", count, limit),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Split the commit so that each marker holds fewer t0s".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::MarkerAlreadyAttached => Diagnostic {
				code: "TXN_025".to_string(),
				rql: None,
				message: "A marker is already attached to this transaction".to_string(),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Attach one marker per transaction".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::ViewMarkersAlreadyAttached {
				view,
			} => Diagnostic {
				code: "TXN_026".to_string(),
				rql: None,
				message: format!("Markers for view {} are already attached to this transaction", view),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Attach the markers of a view once per transaction".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::WatermarkKeyUndecodable {
				key,
			} => Diagnostic {
				code: "TXN_027".to_string(),
				rql: None,
				message: format!("Watermark key {} cannot be decoded", key),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("The stored watermark rows are corrupt; restore the single store".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::HookNameInvalid {
				name,
			} => Diagnostic {
				code: "TXN_029".to_string(),
				rql: None,
				message: format!("Hook name '{}' is not valid", name),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Write the full name, for example prod::users".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::WatermarkValueWidth {
				expected,
				actual,
			} => Diagnostic {
				code: "TXN_028".to_string(),
				rql: None,
				message: format!("Watermark value holds {} bytes, expected {}", actual, expected),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("The stored watermark rows are corrupt; restore the single store".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			TransactionError::Dictionary(err) => err.into_diagnostic(),
		}
	}
}

impl From<TransactionError> for ValueError {
	fn from(err: TransactionError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}

impl From<DictionaryError> for ValueError {
	fn from(err: DictionaryError) -> Self {
		TransactionError::from(err).into()
	}
}
