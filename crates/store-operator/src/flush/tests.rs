// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	panic::{AssertUnwindSafe, catch_unwind},
	slice::from_ref,
	sync::{Arc, mpsc::channel},
	thread::{self, JoinHandle},
	time::Duration,
};

use reifydb_core::{interface::store::WalFloorCheckpoint, wal::lsn::Lsn};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, group::GroupId},
};
use reifydb_runtime::{actor::system::testing::TestingSystem, sync::mutex::Mutex};
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_store_api::operator::{
	api::{Flush, StateRead, StateWrite},
	types::OperatorWrite,
};
use reifydb_value::{byte_size::ByteSize, error::ValueError};

use crate::{
	actor::{Waker, flush::FlushMessage},
	config::{BufferLimits, OperatorPersistentConfig},
	flush::FlushProbe,
	hooks::{Continue, FlushHooks, NoFaults},
	persistent::{
		Fetch,
		sqlite::tests::{group, latest, left, right},
	},
	store::{
		buffered_disk::BufferedDiskOperatorStore,
		tests::buffered_disk::{buffered_disk, insert, row, state},
	},
};

const OP: OperatorId = OperatorId(31);

const NEIGHBOUR: OperatorId = OperatorId(32);

#[derive(Default)]
struct RecordingFloor {
	durable: Mutex<Vec<Lsn>>,
	saved: Mutex<Vec<Lsn>>,
}

impl WalFloorCheckpoint for RecordingFloor {
	fn make_durable(&self, through: Lsn) -> Result<(), ValueError> {
		self.durable.lock().push(through);
		Ok(())
	}

	fn saved_through(&self, through: Lsn) -> Result<(), ValueError> {
		self.saved.lock().push(through);
		Ok(())
	}

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(None)
	}

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(None)
	}
}

fn floored(
	hooks: FlushProbe,
	floor: &Arc<RecordingFloor>,
) -> (BufferedDiskOperatorStore, (TestingSystem, SqliteTempPathGuard)) {
	let checkpoint: Arc<dyn WalFloorCheckpoint> = floor.clone();
	buffered_disk(BufferLimits::default(), hooks, move |tier| {
		OperatorPersistentConfig::opened_with_checkpoint(tier, checkpoint)
	})
}

struct CrashAfterApply {
	at: Lsn,
}

impl FlushHooks for CrashAfterApply {
	fn on_apply(&self, through: Option<Lsn>) -> Continue {
		match through == Some(self.at) {
			true => Continue::Crash,
			false => Continue::Yes,
		}
	}
}

#[test]
fn a_crash_after_apply_never_moves_the_commit_log_floor() {
	// The floor may move only after a flush is saved; moving it on a crash would let the log drop commits replay
	// still needs.
	let floor = Arc::new(RecordingFloor::default());
	let hooks = FlushProbe::Testing(Arc::new(CrashAfterApply {
		at: Lsn::new(5),
	}));
	let (store, _guard) = floored(hooks, &floor);
	store.apply_batch_with_checkpoints(&[insert(OP, 1, "one")], &[], &[], &[], Some(Lsn::new(4))).unwrap();
	store.flush_all();
	assert_eq!(*floor.saved.lock(), vec![Lsn::new(4)], "precondition: the first flush saves through 4");
	store.apply_batch_with_checkpoints(&[insert(OP, 2, "two")], &[], &[], &[], Some(Lsn::new(5))).unwrap();

	let crashed = catch_unwind(AssertUnwindSafe(|| store.flush_all()));

	assert!(crashed.is_err(), "a crash hook must stop the flush like a process crash");
	assert_eq!(
		*floor.durable.lock(),
		vec![Lsn::new(4), Lsn::new(5)],
		"the log must be made durable before the apply"
	);
	assert_eq!(
		*floor.saved.lock(),
		vec![Lsn::new(4)],
		"the commit log floor moved past a flush that crashed before saving"
	);
	assert_eq!(
		*store.flush.last_saved.lock(),
		Some(Lsn::new(4)),
		"last saved moved past a flush that crashed before saving"
	);
	assert_eq!(store.persistent.get(OP, &[state(2)]).unwrap(), vec![Some(row("two"))], "the apply itself landed");
}

#[test]
fn a_no_faults_probe_flushes_exactly_like_no_probe() {
	// The probe must be inert without faults, otherwise every hooked test measures a different flush than
	// production runs.
	let plain_floor = Arc::new(RecordingFloor::default());
	let hooked_floor = Arc::new(RecordingFloor::default());
	let (plain, _plain_guard) = floored(FlushProbe::Off, &plain_floor);
	let (hooked, _hooked_guard) = floored(FlushProbe::Testing(Arc::new(NoFaults)), &hooked_floor);

	for store in [&plain, &hooked] {
		store.apply_batch_with_checkpoints(&[insert(OP, 1, "one")], &[], &[], &[], Some(Lsn::new(5))).unwrap();
		store.flush_all();
		store.apply_batch_with_checkpoints(&[insert(OP, 2, "two")], &[], &[], &[], Some(Lsn::new(6))).unwrap();
		store.flush_all();
	}

	assert_eq!(*hooked_floor.saved.lock(), *plain_floor.saved.lock());
	assert_eq!(*hooked_floor.saved.lock(), vec![Lsn::new(5), Lsn::new(6)]);
	assert_eq!(hooked.saved_lsn().unwrap(), plain.saved_lsn().unwrap());
	let keys = [state(1), state(2)];
	assert_eq!(hooked.state_get(OP, &keys).unwrap(), plain.state_get(OP, &keys).unwrap());
	assert_eq!(hooked.persistent.get(OP, &keys).unwrap(), vec![Some(row("one")), Some(row("two"))]);
}

#[test]
fn crossing_the_dirty_limit_wakes_the_flusher_once_until_the_flush_settles() {
	// One wake per crossing: a wake per write floods the flush mailbox, no wake leaves the buffer growing
	// unbounded.
	let limits = BufferLimits {
		dirty_bytes: ByteSize::from_mib(64),
		dirty_entries: 2,
	};
	let (store, _guard) = buffered_disk(limits, FlushProbe::Off, OperatorPersistentConfig::opened);
	let (waker, seen) = Waker::recording();
	store.flush.attach_flusher(waker);
	let pressure = |seen: &Mutex<Vec<FlushMessage>>| {
		seen.lock().iter().filter(|message| matches!(message, FlushMessage::Pressure)).count()
	};

	store.apply_batch_with_checkpoints(&[insert(OP, 1, "a"), insert(OP, 2, "b")], &[], &[], &[], None).unwrap();
	assert_eq!(pressure(&seen), 0, "a buffer at its limit is not over it");

	store.apply_batch_with_checkpoints(&[insert(OP, 3, "c")], &[], &[], &[], None).unwrap();
	store.apply_batch_with_checkpoints(&[insert(OP, 4, "d")], &[], &[], &[], None).unwrap();
	assert_eq!(pressure(&seen), 1, "every write past the limit woke the flusher again");

	store.flush_all();
	store.apply_batch_with_checkpoints(
		&[insert(OP, 5, "e"), insert(OP, 6, "f"), insert(OP, 7, "g")],
		&[],
		&[],
		&[],
		None,
	)
	.unwrap();
	assert_eq!(pressure(&seen), 2, "a settled flush must re-arm the wake for the next crossing");
}

fn set(operator: OperatorId, key: GroupStateKey, body: &str) -> OperatorWrite {
	OperatorWrite::Insert {
		operator,
		key,
		post: row(body),
	}
}

fn commit(store: &BufferedDiskOperatorStore, writes: &[OperatorWrite], forgets: &[(OperatorId, GroupId)]) {
	store.apply_batch_with_checkpoints(writes, &[], &[], forgets, None).unwrap();
}

fn persisted(store: &BufferedDiskOperatorStore) -> u64 {
	store.flush.metrics(&store.buffer).persisted
}

#[test]
fn rows_of_a_group_forgotten_in_the_same_flush_never_reach_the_batch() {
	// Without the skip every short lived group is written and deleted in one transaction, for nothing.
	let (store, _guard) = buffered_disk(BufferLimits::default(), FlushProbe::Off, OperatorPersistentConfig::opened);
	commit(&store, &[set(OP, left(group(7), 1), "a"), set(OP, right(group(7), 1), "b")], &[(OP, group(7))]);

	store.flush_all();

	assert_eq!(persisted(&store), 0, "rows of a forgotten group were handed to sqlite");
	assert_eq!(store.state_get(OP, &[left(group(7), 1), right(group(7), 1)]).unwrap(), vec![None, None]);
}

#[test]
fn a_skip_never_reaches_another_group_another_operator_or_the_root_group() {
	// A skip that is too wide loses live state without any error.
	let (store, _guard) = buffered_disk(BufferLimits::default(), FlushProbe::Off, OperatorPersistentConfig::opened);
	let kept = [(OP, left(group(9), 1)), (NEIGHBOUR, left(group(7), 1)), (OP, latest(group(7)))];
	let mut writes: Vec<_> = kept.iter().map(|(operator, key)| set(*operator, key.clone(), "kept")).collect();
	writes.push(set(OP, left(group(7), 1), "doomed"));
	commit(&store, &writes, &[(OP, group(7))]);

	store.flush_all();

	assert_eq!(persisted(&store), kept.len() as u64, "exactly the live rows must be handed to sqlite");
	for (operator, key) in kept {
		assert_eq!(store.persistent.get(operator, from_ref(&key)).unwrap(), vec![Some(row("kept"))]);
	}
}

#[test]
fn a_forget_still_deletes_the_rows_an_earlier_flush_stored() {
	// Skipping the delete along with the writes would leave the older rows on disk forever.
	let (store, _guard) = buffered_disk(BufferLimits::default(), FlushProbe::Off, OperatorPersistentConfig::opened);
	let (old, new) = (left(group(7), 1), left(group(7), 2));
	commit(&store, &[set(OP, old.clone(), "old")], &[]);
	store.flush_all();
	assert_eq!(
		store.persistent.get(OP, from_ref(&old)).unwrap(),
		vec![Some(row("old"))],
		"precondition: the older row is on disk"
	);
	commit(&store, &[set(OP, new.clone(), "new")], &[(OP, group(7))]);

	store.flush_all();

	assert_eq!(persisted(&store), 1, "only the first flush had a row to write");
	assert_eq!(store.persistent.get(OP, &[old, new]).unwrap(), vec![None, None]);
}

#[test]
fn a_group_written_again_after_its_forget_was_flushed_is_stored() {
	// A forget that outlives its own flush would swallow every later row of the group.
	let (store, _guard) = buffered_disk(BufferLimits::default(), FlushProbe::Off, OperatorPersistentConfig::opened);
	let key = left(group(7), 1);
	commit(&store, &[set(OP, key.clone(), "first")], &[(OP, group(7))]);
	store.flush_all();
	commit(&store, &[set(OP, key.clone(), "again")], &[]);

	store.flush_all();

	assert_eq!(store.persistent.get(OP, from_ref(&key)).unwrap(), vec![Some(row("again"))]);
}

struct FlushInTheGap {
	saved: Mutex<Vec<Lsn>>,
	gap: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl WalFloorCheckpoint for FlushInTheGap {
	fn make_durable(&self, _through: Lsn) -> Result<(), ValueError> {
		Ok(())
	}

	fn saved_through(&self, through: Lsn) -> Result<(), ValueError> {
		self.saved.lock().push(through);
		Ok(())
	}

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(None)
	}

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError> {
		// The gap runs after the head is read, otherwise the starting commit would already see the newer
		// record.
		let head = Lsn::new(4);
		let gap = self.gap.lock().take();
		if let Some(gap) = gap {
			gap();
		}
		Ok(Some(head))
	}
}

#[test]
fn a_commit_that_starts_during_a_flush_never_moves_the_saved_position_back() {
	// A head read before a flush but noted after it must never lower the next flush below the last one.
	let floor = Arc::new(FlushInTheGap {
		saved: Mutex::new(Vec::new()),
		gap: Mutex::new(None),
	});
	let checkpoint: Arc<dyn WalFloorCheckpoint> = floor.clone();
	let (store, _guard) = buffered_disk(BufferLimits::default(), FlushProbe::Off, move |tier| {
		OperatorPersistentConfig::opened_with_checkpoint(tier, checkpoint)
	});
	let other = store.clone();
	let flusher: Arc<Mutex<Option<JoinHandle<()>>>> = Arc::new(Mutex::new(None));
	let started = flusher.clone();
	*floor.gap.lock() = Some(Box::new(move || {
		let (flushed, wait) = channel();
		*started.lock() = Some(thread::spawn(move || {
			other.apply_batch_with_checkpoints(&[insert(OP, 1, "a")], &[], &[], &[], Some(Lsn::new(5)))
				.unwrap();
			other.flush_all();
			let _ = flushed.send(());
		}));
		// A flush that has to wait for the starting commit never answers here, so this wait must end on its
		// own.
		let _ = wait.recv_timeout(Duration::from_secs(1));
	}));

	let _running = store.begin_commit();
	let flusher = flusher.lock().take().expect("the other commit flushes in the gap");
	flusher.join().expect("the flush in the gap must not fail");
	store.apply_batch_with_checkpoints(&[insert(OP, 2, "b")], &[], &[], &[], Some(Lsn::new(6))).unwrap();
	store.flush_all();

	let saved = floor.saved.lock().clone();
	assert_eq!(saved.len(), 2, "precondition: both flushes save a position");
	assert!(saved.is_sorted(), "the saved position moved back: {saved:?}");
}
