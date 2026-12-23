// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Condvar;

use super::*;

#[test]
fn a_group_page_keeps_every_row_when_a_flush_lands_between_its_persistent_pages() {
	// A flush settling between two sqlite pages drops buffered rows the next page cannot see yet.
	let hook = FlushAfterFirstPage::new();
	let (store, _guard) = hooked_store(hook.clone());
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33), sweep_group(44)];
	seed_groups(&store, &groups);
	flush(&store);
	let doomed: Vec<OperatorWrite> = per_group_pages(&store, &groups)
		.into_iter()
		.take(2)
		.map(|(key, _)| OperatorWrite::Remove {
			operator: OP,
			key,
		})
		.collect();
	store.apply_batch_with_checkpoints(&doomed, &[], &[], &[], Some(next_lsn())).unwrap();
	let expected = per_group_pages(&store, &groups);
	assert_eq!(expected.len(), 14, "four groups of four rows less the two buffered deletes");
	hook.arm(&store);

	let batch = store
		.group_pages(OP, &groups, RowLimit::new(NonZeroU64::new(4).unwrap()), KeyspaceMask::all())
		.unwrap();

	assert!(!hook.settled_inside_the_read(), "a flush settled while a group page was mid-read");
	assert!(batch.has_more, "four of fourteen rows must leave more work");
	assert_eq!(batch.items.into_iter().map(|(key, value)| (key, body(&value))).collect::<Vec<_>>(), expected[..4]);
	assert_eq!(group_page(&store, &groups), expected, "the settled flush must leave the same rows readable");
}

#[test]
fn a_flush_landing_inside_a_write_loses_none_of_its_removals() {
	let (store, _guard) = store_fixture();
	let rows: Vec<OperatorWrite> = (0..8).map(|suffix| insert(suffix, "v")).collect();
	store.apply_batch_with_checkpoints(&rows, &[], &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	assert_eq!(
		store.walk(all(), WalkStep::new(NonZeroU64::new(1024).unwrap())).map(|item| item.unwrap()).count(),
		8,
		"control: the read claims the range"
	);

	let flusher: Arc<Mutex<Option<JoinHandle<()>>>> = Arc::default();
	let handle = Arc::clone(&flusher);
	store.attach_write_interlock(Box::new(move |store| {
		let store = store.clone();
		let (done, finished) = channel();
		*handle.lock().unwrap() = Some(spawn(move || {
			store.flush_all();
			let _ = done.send(());
		}));
		let _ = finished.recv_timeout(Duration::from_secs(2));
	}));
	let removes: Vec<OperatorWrite> = (0..7).map(|suffix| remove(suffix)).collect();
	store.apply_batch_with_checkpoints(&removes, &[], &[], &[], Some(next_lsn())).unwrap();
	flusher.lock().unwrap().take().expect("the write must reach the hook").join().unwrap();

	assert_eq!(
		store.walk(all(), WalkStep::new(NonZeroU64::new(1024).unwrap())).map(|item| item.unwrap()).count(),
		1,
		"the one live row must still be read"
	);
}

#[test]
fn commits_of_two_operators_apply_at_the_same_time() {
	// without a shared guard every committer waits for every other one, so more shards add no speed.
	let (store, _guard) = store_fixture();
	let inside = Arc::new((Mutex::new(0usize), Condvar::new()));
	let met = Arc::new(AtomicU64::new(0));
	{
		let (inside, met) = (Arc::clone(&inside), Arc::clone(&met));
		store.attach_write_interlock(Box::new(move |_| {
			let (count, changed) = &*inside;
			let mut entered = count.lock().unwrap();
			*entered += 1;
			changed.notify_all();
			let (_entered, wait) = changed
				.wait_timeout_while(entered, Duration::from_secs(2), |count| *count < 2)
				.unwrap();
			if !wait.timed_out() {
				met.fetch_add(1, Ordering::SeqCst);
			}
		}));
	}
	let commits: Vec<JoinHandle<()>> = [OP, OperatorId(2)]
		.into_iter()
		.map(|operator| {
			let store = store.clone();
			spawn(move || {
				let write = OperatorWrite::Insert {
					operator,
					key: GroupStateKey::bound_unchecked(key(1)),
					post: row("v"),
				};
				store.apply_batch_with_checkpoints(&[write], &[], &[], &[], Some(next_lsn())).unwrap();
			})
		})
		.collect();
	for commit in commits {
		commit.join().unwrap();
	}
	assert_eq!(met.load(Ordering::SeqCst), 2, "both commits must be inside the apply together");
}

#[test]
fn a_flush_waits_for_the_commit_that_is_still_applying() {
	// a flush that cuts a running commit stores part of it, and nothing can replay the rest.
	let (store, _guard) = store_fixture();
	let flusher: Arc<Mutex<Option<JoinHandle<()>>>> = Arc::default();
	let overtook = Arc::new(AtomicBool::new(false));
	{
		let (handle, overtook) = (Arc::clone(&flusher), Arc::clone(&overtook));
		store.attach_write_interlock(Box::new(move |store| {
			let store = store.clone();
			let (done, finished) = channel();
			*handle.lock().unwrap() = Some(spawn(move || {
				store.flush_all();
				let _ = done.send(());
			}));
			let finished = finished.recv_timeout(Duration::from_secs(1)).is_ok();
			overtook.store(finished, Ordering::SeqCst);
		}));
	}
	store.apply_batch_with_checkpoints(&[insert(1, "v")], &[], &[], &[], Some(next_lsn())).unwrap();
	flusher.lock().unwrap().take().expect("the write must reach the hook").join().unwrap();

	assert!(!overtook.load(Ordering::SeqCst), "the flush finished while the commit was still applying");
	assert_eq!(stored_keys(&store).len(), 1, "the waiting flush must store the commit once it is done");
}
