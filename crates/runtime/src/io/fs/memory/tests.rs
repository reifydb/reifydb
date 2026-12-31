// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::io::fs::{
	Create, Len, Mkdir, Open, OpenMut, Pread, Pwrite, ReadDir, RemoveDir, Rename, SyncData, SyncDir, Truncate,
	Unlink,
};

fn read_all(file: &MemoryFileMut) -> Vec<u8> {
	let len = file.len().unwrap() as usize;
	let mut buf = vec![0u8; len];
	assert_eq!(file.pread(0, &mut buf).unwrap(), len);
	buf
}

#[test]
fn create_leaves_every_sector_unwritten_and_zeroed() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	assert_eq!(file.sector_states(), vec![SectorState::Unwritten; 2]);
	assert_eq!(read_all(&file), vec![0u8; 1024]);
}

#[test]
fn write_dirties_every_grazed_sector_whole() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 2048).unwrap();
	assert_eq!(file.pwrite(500, &[7u8; 20]).unwrap(), 20);
	assert_eq!(
		file.sector_states(),
		vec![SectorState::Dirty, SectorState::Dirty, SectorState::Unwritten, SectorState::Unwritten]
	);
}

#[test]
fn sync_promotes_every_dirty_sector() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 2048).unwrap();
	file.pwrite(0, &[1u8; 600]).unwrap();
	file.sync_data().unwrap();
	assert_eq!(
		file.sector_states(),
		vec![SectorState::Durable, SectorState::Durable, SectorState::Unwritten, SectorState::Unwritten]
	);
}

#[test]
fn write_masked_skips_unmasked_sectors_but_reports_full_length() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 1536).unwrap();
	let mut mask = SectorMask::empty(3);
	mask.set(0);
	mask.set(2);
	assert_eq!(file.write_masked(0, &[0xABu8; 1536], &mask).unwrap(), 1536);
	let bytes = read_all(&file);
	assert!(bytes[0..512].iter().all(|byte| *byte == 0xAB));
	assert!(bytes[512..1024].iter().all(|byte| *byte == 0));
	assert!(bytes[1024..1536].iter().all(|byte| *byte == 0xAB));
	assert_eq!(file.sector_states(), vec![SectorState::Dirty, SectorState::Unwritten, SectorState::Dirty]);
}

#[test]
fn mask_ignores_out_of_range_indices() {
	let mut mask = SectorMask::empty(2);
	mask.set(5);
	assert_eq!(mask.sectors(), 2);
	assert!(!mask.is_set(5));
	let mut full = SectorMask::full(2);
	full.clear(1);
	assert!(full.is_set(0));
	assert!(!full.is_set(1));
}

#[test]
fn pread_round_trips_clamps_and_stops_at_the_end() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 10).unwrap();
	file.pwrite(0, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).unwrap();
	let mut buf = [0u8; 4];
	assert_eq!(file.pread(2, &mut buf).unwrap(), 4);
	assert_eq!(buf, [3, 4, 5, 6]);
	let mut tail = [0u8; 16];
	assert_eq!(file.pread(5, &mut tail).unwrap(), 5);
	assert_eq!(&tail[..5], &[6, 7, 8, 9, 10]);
	assert_eq!(file.pread(10, &mut tail).unwrap(), 0);
	assert_eq!(file.pread(9999, &mut tail).unwrap(), 0);
}

#[test]
fn write_past_the_end_grows_bytes_and_sectors_together() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 0).unwrap();
	assert!(file.sector_states().is_empty());
	assert_eq!(file.pwrite(1000, &[9u8; 10]).unwrap(), 10);
	assert_eq!(file.len().unwrap(), 1010);
	assert_eq!(file.sector_states(), vec![SectorState::Unwritten, SectorState::Dirty]);
	assert_eq!(fs.open(Path::new("/a")).unwrap().sector_states().len(), 2);
}

#[test]
fn truncate_shortens_bytes_and_sector_states_together() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 2048).unwrap();
	file.pwrite(0, &[3u8; 2048]).unwrap();
	file.truncate(600).unwrap();
	assert_eq!(file.len().unwrap(), 600);
	assert_eq!(file.sector_states().len(), 2);
	file.truncate(100).unwrap();
	assert_eq!(file.sector_states().len(), 1);
	assert_eq!(read_all(&file), vec![3u8; 100]);
	file.truncate(1024).unwrap();
	assert_eq!(file.sector_states(), vec![SectorState::Dirty, SectorState::Unwritten]);
}

#[test]
fn crash_reverts_dirty_sectors_to_their_prior_bytes_and_state() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	file.pwrite(0, &[1u8; 512]).unwrap();
	file.sync_data().unwrap();
	file.pwrite(0, &[2u8; 512]).unwrap();
	file.pwrite(512, &[2u8; 512]).unwrap();
	fs.crash();
	let bytes = read_all(&file);
	assert!(bytes[0..512].iter().all(|byte| *byte == 1));
	assert!(bytes[512..1024].iter().all(|byte| *byte == 0));
	assert_eq!(file.sector_states(), vec![SectorState::Durable, SectorState::Unwritten]);
}

#[test]
fn remove_dir_takes_every_nested_file_and_dir_and_leaves_siblings() {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new("/wal")).unwrap();
	fs.mkdir(Path::new("/wal/p0")).unwrap();
	fs.create(Path::new("/wal/p0/seg"), 8).unwrap();
	fs.mkdir(Path::new("/walnut")).unwrap();
	fs.create(Path::new("/walnut/keep"), 8).unwrap();

	fs.remove_dir(Path::new("/wal")).unwrap();

	assert!(matches!(fs.open(Path::new("/wal/p0/seg")), Err(FsError::NotFound(_))));
	assert!(matches!(fs.read_dir(Path::new("/wal")), Err(FsError::NotFound(_))));
	assert!(fs.open(Path::new("/walnut/keep")).is_ok(), "a sibling sharing the name prefix must survive");
	fs.mkdir(Path::new("/wal")).expect("the removed path is free for a rebuild");
}

#[test]
fn crash_after_truncate_drops_shadow_beyond_the_new_end() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 2048).unwrap();
	file.pwrite(1536, &[8u8; 512]).unwrap();
	file.truncate(512).unwrap();
	fs.crash();
	assert_eq!(file.len().unwrap(), 512);
	assert_eq!(file.sector_states(), vec![SectorState::Unwritten]);
}

#[test]
fn sync_clears_the_shadow_so_a_later_crash_keeps_the_data() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 512).unwrap();
	file.pwrite(0, &[5u8; 512]).unwrap();
	file.sync_data().unwrap();
	fs.crash();
	assert_eq!(read_all(&file), vec![5u8; 512]);
	assert_eq!(file.sector_states(), vec![SectorState::Durable]);
}

#[test]
fn sector_size_is_configurable_and_consistent() {
	let fs = MemoryFs::with_sector_bytes(64);
	let file = fs.create(Path::new("/a"), 100).unwrap();
	assert_eq!(file.sector_bytes(), 64);
	assert_eq!(file.sector_states().len(), 2);
	file.pwrite(0, &[1u8; 100]).unwrap();
	assert_eq!(file.sector_states(), vec![SectorState::Dirty, SectorState::Dirty]);

	let wide = MemoryFs::new();
	let file = wide.create(Path::new("/a"), 100).unwrap();
	assert_eq!(file.sector_bytes(), SECTOR_BYTES);
	file.pwrite(0, &[1u8; 100]).unwrap();
	assert_eq!(file.sector_states(), vec![SectorState::Dirty]);
}

#[test]
fn mkdir_needs_a_parent_directory_and_rejects_an_existing_path() {
	let fs = MemoryFs::new();
	assert_eq!(fs.mkdir(Path::new("/a/b")), Err(FsError::NotFound(PathBuf::from("/a/b"))));
	fs.mkdir(Path::new("/a")).unwrap();
	assert_eq!(fs.mkdir(Path::new("/a")), Err(FsError::AlreadyExists(PathBuf::from("/a"))));
	fs.create(Path::new("/a/f"), 0).unwrap();
	assert_eq!(fs.mkdir(Path::new("/a/f")), Err(FsError::AlreadyExists(PathBuf::from("/a/f"))));
}

#[test]
fn create_needs_a_parent_directory_and_rejects_an_existing_path() {
	let fs = MemoryFs::new();
	assert!(fs.create(Path::new("/a/f"), 0).is_err());
	fs.mkdir(Path::new("/a")).unwrap();
	fs.create(Path::new("/a/f"), 0).unwrap();
	assert_eq!(fs.create(Path::new("/a/f"), 0).err(), Some(FsError::AlreadyExists(PathBuf::from("/a/f"))));
}

#[test]
fn open_and_open_mut_report_a_missing_file() {
	let fs = MemoryFs::new();
	assert_eq!(fs.open(Path::new("/a")).err(), Some(FsError::NotFound(PathBuf::from("/a"))));
	assert_eq!(fs.open_mut(Path::new("/a")).err(), Some(FsError::NotFound(PathBuf::from("/a"))));
	fs.create(Path::new("/a"), 8).unwrap();
	let file = fs.open(Path::new("/a")).unwrap();
	assert_eq!(file.path(), Path::new("/a"));
	assert_eq!(file.len().unwrap(), 8);
	assert_eq!(file.sector_bytes(), SECTOR_BYTES);
	assert_eq!(file.sector_states(), vec![SectorState::Unwritten]);
}

#[test]
fn open_shares_the_state_with_the_creating_handle() {
	let fs = MemoryFs::new();
	let writer = fs.create(Path::new("/a"), 512).unwrap();
	writer.pwrite(0, &[4u8; 8]).unwrap();
	let reader = fs.open(Path::new("/a")).unwrap();
	let mut buf = [0u8; 8];
	assert_eq!(reader.pread(0, &mut buf).unwrap(), 8);
	assert_eq!(buf, [4u8; 8]);
	assert_eq!(reader.sector_states(), vec![SectorState::Dirty]);
}

#[test]
fn read_dir_lists_direct_children_in_ascending_order() {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new("/d")).unwrap();
	fs.mkdir(Path::new("/d/sub")).unwrap();
	fs.create(Path::new("/d/c"), 0).unwrap();
	fs.create(Path::new("/d/a"), 0).unwrap();
	fs.create(Path::new("/d/sub/deep"), 0).unwrap();
	assert_eq!(
		fs.read_dir(Path::new("/d")).unwrap(),
		vec![PathBuf::from("/d/a"), PathBuf::from("/d/c"), PathBuf::from("/d/sub")]
	);
	assert_eq!(fs.read_dir(Path::new("/nope")).err(), Some(FsError::NotFound(PathBuf::from("/nope"))));
	assert_eq!(fs.read_dir(Path::new("/d/a")).err(), Some(FsError::NotADirectory(PathBuf::from("/d/a"))));
}

#[test]
fn rename_moves_the_entry_and_keeps_the_contents() {
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 512).unwrap();
	file.pwrite(0, &[6u8; 4]).unwrap();
	fs.rename(Path::new("/a"), Path::new("/b")).unwrap();
	assert_eq!(fs.open(Path::new("/a")).err(), Some(FsError::NotFound(PathBuf::from("/a"))));
	let moved = fs.open(Path::new("/b")).unwrap();
	let mut buf = [0u8; 4];
	assert_eq!(moved.pread(0, &mut buf).unwrap(), 4);
	assert_eq!(buf, [6u8; 4]);
	assert_eq!(fs.rename(Path::new("/a"), Path::new("/c")).err(), Some(FsError::NotFound(PathBuf::from("/a"))));
}

#[test]
fn rename_into_a_missing_directory_leaves_the_source_in_place() {
	let fs = MemoryFs::new();
	fs.create(Path::new("/a"), 0).unwrap();
	assert_eq!(fs.rename(Path::new("/a"), Path::new("/d/b")).err(), Some(FsError::NotFound(PathBuf::from("/d/b"))));
	assert!(fs.open(Path::new("/a")).is_ok());
}

#[test]
fn unlink_removes_the_entry_or_reports_it_missing() {
	let fs = MemoryFs::new();
	fs.create(Path::new("/a"), 0).unwrap();
	fs.unlink(Path::new("/a")).unwrap();
	assert_eq!(fs.unlink(Path::new("/a")).err(), Some(FsError::NotFound(PathBuf::from("/a"))));
}

#[test]
fn sync_dir_checks_the_directory_exists() {
	let fs = MemoryFs::new();
	fs.sync_dir(Path::new("/")).unwrap();
	assert_eq!(fs.sync_dir(Path::new("/d")).err(), Some(FsError::NotFound(PathBuf::from("/d"))));
	fs.mkdir(Path::new("/d")).unwrap();
	fs.sync_dir(Path::new("/d")).unwrap();
}

#[test]
fn a_cloned_handle_shares_one_filesystem() {
	let fs = MemoryFs::new();
	let clone = fs.clone();
	clone.mkdir(Path::new("/d")).unwrap();
	assert_eq!(fs.read_dir(Path::new("/")).unwrap(), vec![PathBuf::from("/d")]);
}

#[test]
fn a_sync_after_a_shrink_and_a_regrow_keeps_what_it_saw_and_nothing_later() {
	// A sync that misses a dirty sector loses saved data in a crash, one that promotes too much keeps unsaved data.
	let fs = MemoryFs::new();
	let file = fs.create(Path::new("/a"), 2048).unwrap();
	file.pwrite(0, &[1u8; 2048]).unwrap();
	file.truncate(512).unwrap();
	file.pwrite(1536, &[2u8; 512]).unwrap();
	file.sync_data().unwrap();
	let synced = [SectorState::Durable, SectorState::Unwritten, SectorState::Unwritten, SectorState::Durable];
	assert_eq!(file.sector_states(), synced);
	let saved = read_all(&file);

	file.pwrite(0, &[3u8; 1024]).unwrap();
	fs.crash();

	assert_eq!(read_all(&file), saved);
	assert_eq!(file.sector_states(), synced);
}

#[test]
fn the_shadow_holds_exactly_the_dirty_sectors_after_every_operation() {
	// Sync visits only shadowed sectors, so a dirty sector outside the shadow would never become durable.
	let fs = MemoryFs::with_sector_bytes(8);
	let file = fs.create(Path::new("/a"), 64).unwrap();
	let mut seed = 7u64;
	let mut pick = |limit: u64| {
		seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		(seed >> 33) % limit
	};
	for step in 0..20_000 {
		let (offset, len) = (pick(120), pick(40) as usize);
		match pick(8) {
			0 => file.truncate(offset).unwrap(),
			1 => file.sync_data().unwrap(),
			2 => fs.crash(),
			3 => {
				let mut mask = SectorMask::full(sector_span(offset, len, 8));
				mask.clear(pick(4) as usize);
				file.write_masked(offset, &vec![step as u8; len], &mask).unwrap();
			}
			_ => {
				file.pwrite(offset, &vec![step as u8; len]).unwrap();
			}
		}
		let data = file.state.data.lock();
		let dirty: Vec<usize> =
			(0..data.sectors.len()).filter(|sector| data.sectors[*sector] == SectorState::Dirty).collect();
		assert_eq!(data.shadow.keys().copied().collect::<Vec<_>>(), dirty, "step {step}");
	}
}
