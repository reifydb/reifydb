// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::log::{LogIndex, NodeId, Term};
use reifydb_runtime::{
	io::fs::{
		Mkdir, Pwrite,
		memory::MemoryFs,
		testing::{FileId, SyncOutcome, TestingFs, TestingHooks},
	},
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use super::*;
use crate::segment::sync_path;

const DIR: &str = "/log";

fn fixture() -> (MemoryFs, PathBuf) {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new(DIR)).unwrap();
	(fs, PathBuf::from(DIR))
}

fn slot_path(dir: &Path, at: usize) -> PathBuf {
	dir.join(VOTE_NAMES[at])
}

fn state(term: u64, voted_for: u64, commit_index: u64) -> State {
	State {
		term: Term::new(term),
		voted_for: Some(NodeId::new(voted_for)),
		commit_index: LogIndex::new(commit_index),
		..State::EMPTY
	}
}

fn poke(fs: &MemoryFs, path: &Path, offset: u64, bytes: &[u8]) {
	let file = fs.open_mut(path).unwrap();
	assert_eq!(file.pwrite(offset, bytes).unwrap(), bytes.len());
}

fn lay(fs: &MemoryFs, dir: &Path, at: usize, state: State, seq: VoteSeq) {
	let path = slot_path(dir, at);
	let file = match fs.open_mut(&path) {
		Ok(found) => found,
		Err(_) => fs.create(&path, FILE_BYTES as u64).unwrap(),
	};
	assert_eq!(file.pwrite(0, &state.encode(seq)).unwrap(), SLOT_BYTES);
}

fn term_in(fs: &MemoryFs, dir: &Path, at: usize) -> Term {
	let mut raw = [0u8; SLOT_BYTES];
	read_exact(&fs.open(&slot_path(dir, at)).unwrap(), 0, &mut raw).unwrap();
	State::decode(&raw).unwrap().0.term
}

#[test]
fn a_fresh_vote_reads_back_as_no_vote_at_term_zero() {
	let (fs, dir) = fixture();
	let vote = Vote::create(&fs, &dir).unwrap();

	assert_eq!(vote.state(), State::EMPTY);
	assert_eq!(read(&fs, &dir).unwrap(), State::EMPTY);
	assert_eq!(State::EMPTY.voted_for, None);
}

#[test]
fn both_slot_files_are_written_at_create_so_one_bad_write_is_survivable() {
	let (fs, dir) = fixture();
	Vote::<MemoryFs>::create(&fs, &dir).unwrap();

	for at in 0..SLOTS {
		let mut raw = [0u8; SLOT_BYTES];
		read_exact(&fs.open(&slot_path(&dir, at)).unwrap(), 0, &mut raw).unwrap();
		assert!(State::decode(&raw).is_some(), "slot {at} was left unwritten at create");
	}
}

#[test]
fn a_saved_vote_survives_a_reopen() {
	let (fs, dir) = fixture();
	let mut vote = Vote::<MemoryFs>::create(&fs, &dir).unwrap();
	let saved = state(4, 2, 9);
	vote.save(saved).unwrap();

	assert_eq!(Vote::<MemoryFs>::open(&fs, &dir).unwrap().state(), saved);
}

#[test]
fn saves_alternate_files_so_the_live_slot_is_never_the_one_being_written() {
	let (fs, dir) = fixture();
	let mut vote = Vote::<MemoryFs>::create(&fs, &dir).unwrap();
	vote.save(state(1, 1, 0)).unwrap();
	vote.save(state(2, 2, 0)).unwrap();

	assert_eq!(term_in(&fs, &dir, 0), Term::new(2));
	assert_eq!(term_in(&fs, &dir, 1), Term::new(1));
}

#[test]
fn a_torn_write_of_the_newest_slot_falls_back_to_the_previous_vote() {
	let (fs, dir) = fixture();
	let mut vote = Vote::<MemoryFs>::create(&fs, &dir).unwrap();
	let older = state(1, 1, 0);
	vote.save(older).unwrap();
	vote.save(state(2, 2, 0)).unwrap();

	poke(&fs, &slot_path(&dir, 0), 12, &[0xff; 4]);

	assert_eq!(read(&fs, &dir).unwrap(), older);
}

#[test]
fn a_vote_whose_slots_both_fail_is_an_error_and_never_term_zero() {
	let (fs, dir) = fixture();
	let mut vote = Vote::<MemoryFs>::create(&fs, &dir).unwrap();
	vote.save(state(5, 1, 0)).unwrap();

	poke(&fs, &slot_path(&dir, 0), 12, &[0xff; 4]);
	poke(&fs, &slot_path(&dir, 1), 12, &[0xff; 4]);

	assert!(matches!(read(&fs, &dir), Err(StoreLogError::VoteCorrupt { .. })));
}

#[test]
fn one_short_slot_file_is_answered_by_the_other_one() {
	let (fs, dir) = fixture();
	let saved = state(7, 3, 4);
	lay(&fs, &dir, 1, saved, VoteSeq::new(9));
	fs.create(&slot_path(&dir, 0), 8).unwrap();

	assert_eq!(read(&fs, &dir).unwrap(), saved);
}

#[test]
fn a_vote_whose_slots_are_both_short_is_reported_as_truncated() {
	let (fs, dir) = fixture();
	fs.create(&slot_path(&dir, 0), 8).unwrap();
	fs.create(&slot_path(&dir, 1), 8).unwrap();

	assert!(matches!(read(&fs, &dir), Err(StoreLogError::VoteShort { .. })));
}

#[test]
fn the_newest_sequence_wins_regardless_of_which_file_holds_it() {
	let (fs, dir) = fixture();
	let newer = state(9, 3, 1);
	let older = state(2, 4, 1);

	lay(&fs, &dir, 0, newer, VoteSeq::new(8));
	lay(&fs, &dir, 1, older, VoteSeq::new(7));
	assert_eq!(read(&fs, &dir).unwrap(), newer);

	lay(&fs, &dir, 0, older, VoteSeq::new(7));
	lay(&fs, &dir, 1, newer, VoteSeq::new(8));
	assert_eq!(read(&fs, &dir).unwrap(), newer);
}

#[test]
fn a_rewritten_vote_at_the_same_term_wins_on_its_sequence_alone() {
	let (fs, dir) = fixture();
	let first = state(4, 1, 2);
	let second = state(4, 2, 2);

	lay(&fs, &dir, 0, second, VoteSeq::new(11));
	lay(&fs, &dir, 1, first, VoteSeq::new(10));

	assert_eq!(read(&fs, &dir).unwrap(), second);
}

#[test]
fn the_sequence_advances_by_one_on_every_save() {
	let (fs, dir) = fixture();
	let mut vote = Vote::<MemoryFs>::create(&fs, &dir).unwrap();
	let start = vote.seq();
	for term in 1..=4u64 {
		vote.save(state(term, term, 0)).unwrap();
	}

	assert_eq!(vote.seq(), VoteSeq::new(start.as_u64() + 4));
	assert_eq!(Vote::<MemoryFs>::open(&fs, &dir).unwrap().seq(), VoteSeq::new(start.as_u64() + 4));
}

#[derive(Default)]
struct Syncs(AtomicU64);

impl TestingHooks for Syncs {
	fn on_sync(&self, _file: FileId) -> SyncOutcome {
		self.0.fetch_add(1, Ordering::SeqCst);
		SyncOutcome::Honest
	}
}

fn counted() -> (TestingFs, Arc<Syncs>, Vote<TestingFs>) {
	let syncs = Arc::new(Syncs::default());
	let fs = TestingFs::new(MemoryFs::new(), syncs.clone());
	fs.mkdir(Path::new(DIR)).unwrap();
	let vote = Vote::create(&fs, Path::new(DIR)).unwrap();
	syncs.0.store(0, Ordering::SeqCst);
	(fs, syncs, vote)
}

#[test]
fn staging_a_vote_writes_it_without_a_sync() {
	// The cleanup stages under the log lock, so a sync inside stage stalls every commit.
	let (fs, syncs, mut vote) = counted();
	let staged = vote.stage(state(3, 1, 7)).unwrap();

	assert_eq!(syncs.0.load(Ordering::SeqCst), 0, "stage must leave the sync to its caller");
	assert_eq!(vote.state(), state(3, 1, 7));
	assert_eq!(read(&fs, Path::new(DIR)).unwrap(), state(3, 1, 7), "the staged slot must already hold the bytes");
	assert_eq!(staged.path, slot_path(Path::new(DIR), 1), "the token must name the slot the caller has to sync");
}

#[test]
fn a_second_stage_syncs_the_first_slot_before_it_overwrites_the_other() {
	// Without this sync both slots are unsynced at once and one crash can tear the only two copies of the vote.
	let (_fs, syncs, mut vote) = counted();
	vote.stage(state(3, 1, 7)).unwrap();
	vote.stage(state(4, 1, 8)).unwrap();

	assert_eq!(
		syncs.0.load(Ordering::SeqCst),
		1,
		"exactly the pending slot must be synced before the other is written"
	);
}

#[test]
fn a_save_behind_a_stage_syncs_the_staged_slot_first() {
	// A save overwrites the older slot, so the staged one must be on disk first or no durable copy is left.
	let (_fs, syncs, mut vote) = counted();
	vote.stage(state(3, 1, 7)).unwrap();
	vote.save(state(4, 1, 8)).unwrap();

	assert_eq!(syncs.0.load(Ordering::SeqCst), 2, "the staged slot and the saved slot must each be synced once");
}

#[test]
fn a_stage_marked_synced_never_costs_the_next_stage_a_sync() {
	// Otherwise every cleanup pays the previous cleanup's sync under the log lock and the stall is back.
	let (fs, syncs, mut vote) = counted();
	let staged = vote.stage(state(3, 1, 7)).unwrap();
	sync_path(&fs, &staged.path).unwrap();
	vote.synced(&staged);
	syncs.0.store(0, Ordering::SeqCst);
	vote.stage(state(4, 1, 8)).unwrap();

	assert_eq!(syncs.0.load(Ordering::SeqCst), 0);
}

#[test]
fn a_late_synced_mark_for_an_older_stage_never_clears_the_newer_pending_slot() {
	// A stale mark that clears the newer slot lets the next write overwrite the only durable copy.
	let (_fs, syncs, mut vote) = counted();
	let older = vote.stage(state(3, 1, 7)).unwrap();
	vote.stage(state(4, 1, 8)).unwrap();
	vote.synced(&older);
	syncs.0.store(0, Ordering::SeqCst);
	vote.stage(state(5, 1, 9)).unwrap();

	assert_eq!(syncs.0.load(Ordering::SeqCst), 1, "the newer staged slot was still pending and must be synced");
}
