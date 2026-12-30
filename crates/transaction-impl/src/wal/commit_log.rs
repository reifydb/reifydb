// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::commit::{CommitEntry, CommitLog, Loaded},
	wal::{WalRecord, lsn::Lsn},
};
use reifydb_model::common::{ChangeVersion, CommitVersion};
use reifydb_store_log::error::StoreLogError;
use reifydb_transaction_api::error::TransactionError;
use reifydb_value::{byte_size::ByteSize, error::ValueError};
use reifydb_wal::error::WalError;

use crate::wal::WalCommitLog;

impl CommitLog for WalCommitLog {
	fn read(
		&self,
		after: (CommitVersion, Lsn),
		up_to: CommitVersion,
		budget: ByteSize,
	) -> Result<Loaded, ValueError> {
		let (cursor, lsn) = after;
		let from = Lsn::new(lsn.as_u64() + 1);
		let records = match self.wal.replay(from) {
			Ok(records) => records,
			Err(WalError::Purged {
				requested,
				oldest,
			}) => {
				return Err(TransactionError::CommitLogPurged {
					requested,
					oldest,
				}
				.into());
			}
			Err(err) => panic!(
				"commit log read for the {} reader after lsn {} failed to start: {err}",
				self.reader,
				lsn.as_u64()
			),
		};
		let budget = budget.as_bytes().max(1);
		let mut entries: Vec<Arc<CommitEntry>> = Vec::new();
		let mut taken = 0u64;
		for replayed in records {
			let replayed = match replayed {
				Ok(replayed) => replayed,
				Err(WalError::Log(StoreLogError::Purged {
					requested,
					oldest,
					..
				})) => {
					return Err(TransactionError::CommitLogPurged {
						requested: Lsn::from_version(requested).unwrap_or(from),
						oldest: Lsn::from_version(oldest).unwrap_or(Lsn::FIRST),
					}
					.into());
				}
				Err(err) => panic!(
					"commit log read for the {} reader failed after lsn {}: {err}",
					self.reader,
					lsn.as_u64()
				),
			};
			let WalRecord::Multi(record) = replayed.body else {
				continue;
			};
			if record.version <= cursor {
				continue;
			}
			if record.version > up_to {
				break;
			}
			let version = ChangeVersion {
				commit: record.version,
				source: record.source,
			};
			let entry =
				CommitEntry::build(version, replayed.lsn, replayed.at, record.deltas, record.layers);
			if entry.deltas.is_empty() {
				continue;
			}
			let bytes = entry.bytes();
			if !entries.is_empty() && taken + bytes > budget {
				let advance_to =
					entries.last().expect("a cut read holds at least one entry").version.commit;
				return Ok(Loaded {
					entries,
					advance_to,
					more: true,
				});
			}
			taken += bytes;
			entries.push(Arc::new(entry));
		}
		Ok(Loaded {
			entries,
			advance_to: up_to,
			more: false,
		})
	}
}
