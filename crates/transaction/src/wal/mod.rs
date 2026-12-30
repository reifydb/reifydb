// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::VecDeque,
	path::Path,
	sync::{Arc, Weak, atomic::AtomicU64},
};

use reifydb_codec::log::{LogOffset, record::HEADER_BYTES};
use reifydb_core::{
	interface::{
		commit::FlowWal,
		store::{WalFloorCheckpoint, classify_key_of},
	},
	wal::WalRecord,
};
use reifydb_model::{
	common::CommitVersion,
	default::{query::oracle_lsn_step, wal::segment_bytes},
	delta::Delta,
	interface::catalog::{flow::OperatorId, id::durability::Durability},
	key::operator::state::GroupStateKey,
	metrics::{collect::MetricsCollector, sample::MetricsSample},
};
use reifydb_runtime::{
	actor::{mailbox::ActorRef, system::ActorSpawner},
	context::clock::Clock,
	io::fs::{Fs, ReadDir, RemoveDir, SyncDir, memory::MemoryFs},
};
use reifydb_store_commit::store::CommitStore;
use reifydb_store_log::{
	cursor::Cursor,
	error::StoreLogError,
	log::{Log, META_NAME, check_positions},
	partition::Config,
	segment::{Scan, Stop},
};
use reifydb_store_multi::store::multi::classify_deltas;
use reifydb_store_operator::{
	api::{StateRead, StateWrite},
	store::OperatorStore,
	types::classify_slice,
};
use reifydb_store_single::SingleStore;
use reifydb_value::{byte_size::ByteSize, error::ValueError, reifydb_assertions, util::cowvec::CowVec};
use reifydb_wal::{
	error::WalError,
	log_floor::LogFloor,
	lsn::Lsn,
	nop::{NopCursor, NopDevice},
	sync::WalMode,
	wal::Wal,
};

use crate::{
	error::TransactionError,
	multi::{
		oracle::{CommitShared, note_lsn},
		transaction::version::StandardVersionProvider,
	},
};

pub(crate) mod checkpoint;
pub(crate) mod commit_log;
pub(crate) mod device;
pub(crate) mod floor;

const FLOW_READER: &str = "flow";

pub type CommitWal = Wal<WalRecord, CommitDevice>;

pub enum CommitDevice {
	Log(Log<Fs, Clock>),
	Nop(NopDevice, ByteSize),
}

pub enum CommitCursor<'a> {
	Log(Cursor<'a, Fs>),
	Nop(NopCursor),
}

pub fn open_wal(fs: Fs, clock: Clock, dir: &Path, config: WalConfig) -> Result<CommitWal, WalError> {
	let parent = dir.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
	let exists = fs.read_dir(parent).map_err(StoreLogError::from)?.iter().any(|entry| entry == dir);
	let complete = exists
		&& fs.read_dir(dir).map_err(StoreLogError::from)?.iter().any(|entry| entry == &dir.join(META_NAME));
	if exists && !complete {
		fs.remove_dir(dir).map_err(StoreLogError::from)?;
		fs.sync_dir(parent).map_err(StoreLogError::from)?;
	}
	if !complete {
		if config.segment_bytes.as_bytes() <= HEADER_BYTES as u64 {
			return Err(WalError::SegmentTooSmall {
				segment_bytes: config.segment_bytes,
				header: HEADER_BYTES,
			});
		}
		let log_config = Config {
			segment_bytes: config.segment_bytes,
			..Config::default()
		};
		drop(Log::create_detached(fs.clone(), clock.clone(), dir, log_config, 1)?);
	}
	check_positions(&fs, dir)?;
	let (log, scans) = Log::open_detached(fs, clock, dir)?;
	let found = log.segment_bytes(0)?;
	if found != config.segment_bytes {
		return Err(WalError::SegmentBytes {
			configured: config.segment_bytes,
			found,
		});
	}
	let (wal, _) = Wal::open(CommitDevice::Log(log), scans, config.mode)?;
	wal.gc()?;
	Ok(wal)
}

pub struct CommitLogMetrics(CommitWal);

impl CommitLogMetrics {
	pub fn new(wal: CommitWal) -> Self {
		Self(wal)
	}
}

impl MetricsCollector for CommitLogMetrics {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let cursors = self
			.0
			.cursors()
			.unwrap_or_else(|err| panic!("commit log cursors could not be read for metrics: {err}"));
		let appended = cursors.appended.map(Lsn::as_u64).unwrap_or(0);
		let start = cursors.start.map(Lsn::as_u64).unwrap_or(0);
		out.push(MetricsSample::count("commit_log", "appended", appended));
		out.push(MetricsSample::count("commit_log", "durable", cursors.durable.map(Lsn::as_u64).unwrap_or(0)));
		out.push(MetricsSample::bytes("commit_log", "kept_bytes", cursors.bytes));
		for (name, log_floor) in cursors.floors {
			let scope = format!("commit_log::floor::{name}");
			let held = log_floor.map(Lsn::as_u64).unwrap_or(start);
			out.push(MetricsSample::count(scope.clone(), "lsn", held));
			out.push(MetricsSample::count(scope, "lag", appended.saturating_sub(held)));
		}
	}
}

pub fn memory_wal(clock: Clock) -> Result<CommitWal, WalError> {
	memory_wal_with_mode(clock, WalConfigurator::new().configure())
}

pub fn memory_wal_with_mode(clock: Clock, config: WalConfig) -> Result<CommitWal, WalError> {
	open_wal(Fs::Memory(MemoryFs::new()), clock, Path::new("/wal"), config)
}

pub fn nop_wal(segment_bytes: ByteSize) -> Result<CommitWal, WalError> {
	let scan = Scan {
		records: Vec::new(),
		end: LogOffset::ZERO,
		stop: Stop::Unwritten,
	};
	let (wal, _) = Wal::open(CommitDevice::Nop(NopDevice::new(), segment_bytes), vec![scan], WalMode::Off)?;
	Ok(wal)
}

#[derive(Clone, Copy)]
pub struct WalConfig {
	pub mode: WalMode,
	pub segment_bytes: ByteSize,
}

pub struct WalConfigurator {
	mode: WalMode,
	segment_bytes: ByteSize,
}

impl Default for WalConfigurator {
	fn default() -> Self {
		Self {
			mode: WalMode::default(),
			segment_bytes: segment_bytes(),
		}
	}
}

impl WalConfigurator {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn mode(mut self, mode: WalMode) -> Self {
		self.mode = mode;
		self
	}

	pub fn segment_bytes(mut self, segment_bytes: ByteSize) -> Self {
		self.segment_bytes = segment_bytes;
		self
	}

	pub fn configure(self) -> WalConfig {
		WalConfig {
			mode: self.mode,
			segment_bytes: self.segment_bytes,
		}
	}
}

pub fn commit_record_limit(wal: &CommitWal) -> ByteSize {
	wal.device().record_limit().unwrap_or_else(|err| panic!("commit log segment size could not be read: {err}"))
}

pub(crate) fn check_record_size(wal: &CommitWal, encoded: &[u8]) -> Result<(), ValueError> {
	let bytes = (HEADER_BYTES + encoded.len()) as u64;
	let limit = commit_record_limit(wal).as_bytes();
	if bytes > limit {
		return Err(TransactionError::CommitTooLarge {
			bytes,
			limit,
		}
		.into());
	}
	Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointedStore {
	Multi,
	Single,
	Operator,
}

impl CheckpointedStore {
	pub(crate) fn log_floor_name(self) -> &'static str {
		match self {
			CheckpointedStore::Multi => "multi",
			CheckpointedStore::Single => "single",
			CheckpointedStore::Operator => "operator",
		}
	}
}

pub(crate) struct StoreCheckpoint {
	shared: Weak<CommitShared<StandardVersionProvider>>,
	log_floor: LogFloor<WalRecord, CommitDevice>,
}

impl StoreCheckpoint {
	pub(crate) fn new(
		shared: Weak<CommitShared<StandardVersionProvider>>,
		log_floor: LogFloor<WalRecord, CommitDevice>,
	) -> Self {
		Self {
			shared,
			log_floor,
		}
	}

	fn shared(&self) -> Arc<CommitShared<StandardVersionProvider>> {
		self.shared.upgrade().unwrap_or_else(|| {
			panic!("commit log checkpoint for {} outlived its transaction manager", self.log_floor.name())
		})
	}
}

pub struct Recovery {
	pub last: CommitVersion,
	pub lsns: VecDeque<(CommitVersion, Lsn)>,
}

fn is_persistent(delta: &Delta) -> bool {
	classify_key_of(delta.key()).durability() == Durability::Persistent
}

pub fn replay(
	wal: &CommitWal,
	store: &CommitStore,
	saved_through: CommitVersion,
	persisted_high_water: CommitVersion,
) -> Recovery {
	let log_floor_name = CheckpointedStore::Multi.log_floor_name();
	let cursors = wal.cursors().unwrap_or_else(|err| panic!("commit log cursors could not be read at boot: {err}"));
	let from = cursors
		.floors
		.into_iter()
		.find(|(name, _)| name == log_floor_name)
		.and_then(|(_, lsn)| lsn)
		.map_or(Lsn::FIRST, |lsn| Lsn::new(lsn.as_u64() + 1));
	let mut last = saved_through.max(persisted_high_water);
	#[cfg(reifydb_assertions)]
	let mut previous: Option<CommitVersion> = None;
	let mut lsns = VecDeque::new();
	let records = wal
		.replay(from)
		.unwrap_or_else(|err| panic!("commit log replay from lsn {} failed to start: {err}", from.as_u64()));
	for replayed in records {
		let replayed = replayed
			.unwrap_or_else(|err| panic!("commit log replay failed after lsn {}: {err}", from.as_u64()));
		let WalRecord::Multi(record) = replayed.body else {
			continue;
		};
		let version = record.version;
		reifydb_assertions! {
			assert!(
				previous.is_none_or(|previous| version > previous),
				"commit log replay met version {} after version {:?} at lsn {}, so two records claim one \
				 version or a record is out of order",
				version.0,
				previous,
				replayed.lsn.as_u64()
			);
		}
		#[cfg(reifydb_assertions)]
		{
			previous = Some(version);
		}
		last = last.max(version);
		if version > saved_through {
			let persistent = record.deltas.into_iter().filter(is_persistent).collect();
			store.set(version, classify_deltas(&CowVec::new(persistent)));
			note_lsn(&mut lsns, version, replayed.lsn, oracle_lsn_step());
		}
	}
	Recovery {
		last,
		lsns,
	}
}

pub fn replay_single(wal: &CommitWal, store: &SingleStore, saved_lsn: Option<Lsn>, enabled: bool) {
	let _replaying = store.begin_commit();
	let cursors = wal.cursors().unwrap_or_else(|err| panic!("commit log cursors could not be read at boot: {err}"));
	if enabled
		&& let Some(saved) = saved_lsn
		&& cursors.appended.is_none_or(|head| saved > head)
	{
		panic!(
			"single.db is saved through lsn {} but the commit log head is {:?}: replay would skip single \
			 records the commit log holds",
			saved.as_u64(),
			cursors.appended.map(Lsn::as_u64)
		);
	}
	let from = saved_lsn.map_or(cursors.start.unwrap_or(Lsn::FIRST), |lsn| Lsn::new(lsn.as_u64() + 1));
	let records = wal.replay(from).unwrap_or_else(|err| match err {
		WalError::Purged {
			oldest,
			..
		} => panic!(
			"single.db is saved through lsn {} but the commit log starts at lsn {}: gc dropped single \
			 records single.db never received",
			from.as_u64() - 1,
			oldest.as_u64()
		),
		err => panic!("commit log replay of single records from lsn {} failed to start: {err}", from.as_u64()),
	});
	for replayed in records {
		let replayed = replayed.unwrap_or_else(|err| {
			panic!("commit log replay of single records failed after lsn {}: {err}", from.as_u64())
		});
		let WalRecord::Single(record) = replayed.body else {
			continue;
		};
		store.commit_logged(CowVec::new(record.deltas), replayed.lsn).unwrap_or_else(|err| {
			panic!(
				"single record at lsn {} is in the commit log but failed to install in the store at boot: {err}",
				replayed.lsn.as_u64()
			)
		});
	}
}

pub fn replay_operator(wal: &CommitWal, store: &OperatorStore, saved_lsn: Option<Lsn>, enabled: bool) {
	let _replaying = store.begin_commit();
	let cursors = wal.cursors().unwrap_or_else(|err| panic!("commit log cursors could not be read at boot: {err}"));
	if enabled
		&& let Some(saved) = saved_lsn
		&& cursors.appended.is_none_or(|head| saved > head)
	{
		panic!(
			"operator.db is saved through lsn {} but the commit log head is {:?}: replay would skip operator \
			 records the commit log holds",
			saved.as_u64(),
			cursors.appended.map(Lsn::as_u64)
		);
	}
	let from = saved_lsn.map_or(cursors.start.unwrap_or(Lsn::FIRST), |lsn| Lsn::new(lsn.as_u64() + 1));
	let records = wal.replay(from).unwrap_or_else(|err| match err {
		WalError::Purged {
			oldest,
			..
		} => panic!(
			"operator.db is saved through lsn {} but the commit log starts at lsn {}: gc dropped operator \
			 records operator.db never received",
			from.as_u64() - 1,
			oldest.as_u64()
		),
		err => panic!(
			"commit log replay of operator records from lsn {} failed to start: {err}",
			from.as_u64()
		),
	});
	for replayed in records {
		let replayed = replayed.unwrap_or_else(|err| {
			panic!("commit log replay of operator records failed after lsn {}: {err}", from.as_u64())
		});
		let WalRecord::Multi(record) = replayed.body else {
			continue;
		};
		let last = record.operator.slices.len();
		for (at, slice) in record.operator.slices.iter().enumerate() {
			let probes: Vec<(OperatorId, GroupStateKey)> =
				slice.writes.iter().map(|(operator, key, _)| (*operator, key.clone())).collect();
			let existed = store.state_exists(&probes).unwrap_or_else(|err| {
				panic!(
					"operator state existence for lsn {} could not be probed at boot: {err}",
					replayed.lsn.as_u64()
				)
			});
			store.apply_batch_with_checkpoints(
				&classify_slice(slice, &existed),
				&slice.checkpoints,
				&slice.deletes,
				&slice.forgets,
				(at + 1 == last).then_some(replayed.lsn),
			)
			.unwrap_or_else(|err| {
				panic!(
					"operator state for lsn {} is in the commit log but failed to apply at boot: {err}",
					replayed.lsn.as_u64()
				)
			});
		}
	}
}

pub fn floor_checkpoint(wal: &CommitWal, store: CheckpointedStore) -> Arc<dyn WalFloorCheckpoint> {
	let name = store.log_floor_name();
	let log_floor =
		wal.floor(name).unwrap_or_else(|err| panic!("commit log floor {name} could not be taken: {err}"));
	Arc::new(WalFloorCheckpointer {
		wal: wal.clone(),
		floor: log_floor,
	})
}

struct WalFloorCheckpointer {
	wal: CommitWal,
	floor: LogFloor<WalRecord, CommitDevice>,
}

pub fn flow_wal(wal: &CommitWal, spawner: &ActorSpawner) -> FlowWal {
	let log_floor = wal
		.floor(FLOW_READER)
		.unwrap_or_else(|err| panic!("commit log floor {FLOW_READER} could not be taken: {err}"));
	FlowWal {
		log: Arc::new(WalCommitLog::new(wal.clone(), FLOW_READER)),
		floor: Arc::new(WalCommitFloor::spawn(wal.clone(), log_floor, spawner)),
	}
}

struct WalCommitFloor {
	target: Arc<FloorTarget>,
	advancer: ActorRef<FloorKick>,
	spawner: ActorSpawner,
}

struct FloorTarget {
	wal: CommitWal,
	floor: LogFloor<WalRecord, CommitDevice>,
	requested: AtomicU64,
}

struct FloorKick;

struct FloorAdvancer {
	target: Arc<FloorTarget>,
}

pub struct WalCommitLog {
	wal: CommitWal,
	reader: String,
}

impl WalCommitLog {
	pub fn new(wal: CommitWal, reader: impl Into<String>) -> Self {
		Self {
			wal,
			reader: reader.into(),
		}
	}
}
