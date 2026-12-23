// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::fixture::column::{PauseOnObjectSyncDir, PauseOnRemove};

use super::*;

#[test]
fn a_sweep_delete_paused_after_the_catalog_commit_leaves_an_orphan_and_the_latest_reads() {
	// Otherwise a crash at the old-file delete can lose the latest block or its file.
	let memory = MemoryFs::new();
	let (hook, pause) = PauseOnRemove::new();
	let hook = Arc::new(hook);
	let db = TestDb::builder()
		.running_clock()
		.with_storage_config(StorageConfig {
			series_merge_file_delay: Duration::from_seconds(1).unwrap(),
			..ticking()
		})
		.with_column_store(memory_store(memory.clone(), Arc::new(FsNoFaults), hook.clone()).expect("store"))
		.memory();
	create_series(&db);
	insert_rows(&db, 0..1);
	let oldest = await_block(&db, 1);
	insert_rows(&db, 1..2);
	let merged = await_block(&db, 2);
	let folder = Path::new(MEMORY_ROOT).join(series_id(&db).to_string());
	// The sweep must remove files in name order, otherwise the older merged input sits beside the paused one.
	let first = file_names(&memory, &folder)
		.into_iter()
		.find(|name| *name != oldest.id.0 && *name != merged.id.0)
		.expect("the second merged input must still have its file before the sweep delay passes");
	hook.target(first);

	let removing =
		pause.reached(Duration::from_seconds(5).unwrap()).expect("the old file delete was never reached");

	assert_eq!(removing, first, "the delete must target the previous block");
	let blocks = series_blocks(&db);
	assert_eq!(blocks.len(), 1, "the catalog must already have dropped the old row when its file is deleted");
	assert_eq!(blocks[0].row_count, 2, "the committed row must be the latest block");
	let latest = BlockFileKey::of(&blocks[0]);
	assert_eq!(
		file_names(&memory, &folder),
		BTreeSet::from([first, latest.name]),
		"a crash here must leave the old file as an orphan next to the latest"
	);
	let restarted =
		memory_store(memory.clone(), Arc::new(FsNoFaults), Arc::new(NoFaults)).expect("reopen column dir");
	let data = restarted
		.open(&latest)
		.expect("open latest block")
		.expect("the latest block must have its file on disk")
		.read(None)
		.expect("read latest block");
	assert_eq!(data.len(), 2, "a fresh store over the same folder must read the latest block whole");

	pause.release();
	db.poll_until(
		|| (file_names(&memory, &folder) == BTreeSet::from([latest.name])).then_some(()),
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.expect("the old file must be deleted once the delete runs");
}

#[test]
fn the_block_row_stays_invisible_until_its_object_folder_is_synced() {
	// Otherwise a catalog row can point at a file whose folder entry a crash would drop.
	let (hook, pause) = PauseOnObjectSyncDir::new();
	let hook = Arc::new(hook);
	let db = memory_db(memory_store(MemoryFs::new(), hook.clone(), Arc::new(NoFaults)).expect("store"));
	create_series(&db);
	let series = series_id(&db);
	hook.target(series);
	insert_rows(&db, 0..3);

	let syncing =
		pause.reached(Duration::from_seconds(5).unwrap()).expect("the object folder sync was never reached");

	assert_eq!(syncing, PathBuf::from(MEMORY_ROOT).join(series.to_string()));
	assert!(series_blocks(&db).is_empty(), "no block row may be visible before its folder is synced");
	pause.release();
	await_block(&db, 3);
}
