// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing_core::tempdir::temp_dir;

use super::*;

#[test]
fn test_config_fluent_api() {
	let config = SqliteConfig::new("/tmp/test.reifydb")
		.synchronous_mode(SynchronousMode::Normal)
		.temp_store(TempStore::Memory)
		.cache_size(ByteSize::from_kib(30000))
		.flags(OpenFlags::new().read_write(true).create(true).full_mutex(true));

	assert_eq!(config.path, DbPath::File(PathBuf::from("/tmp/test.reifydb")));
	assert_eq!(config.synchronous_mode, Some(SynchronousMode::Normal));
	assert_eq!(config.temp_store, Some(TempStore::Memory));
	assert_eq!(config.cache_size, Some(ByteSize::from_kib(30000)));
	assert!(config.flags.read_write);
	assert!(config.flags.create);
	assert!(config.flags.full_mutex);
}

#[test]
fn test_enum_string_conversion() {
	assert_eq!(SynchronousMode::Normal.as_str(), "NORMAL");
	assert_eq!(TempStore::Memory.as_str(), "MEMORY");
}

#[test]
fn test_all_synchronous_modes() {
	assert_eq!(SynchronousMode::Off.as_str(), "OFF");
	assert_eq!(SynchronousMode::Normal.as_str(), "NORMAL");
	assert_eq!(SynchronousMode::Full.as_str(), "FULL");
	assert_eq!(SynchronousMode::Extra.as_str(), "EXTRA");
}

#[test]
fn test_all_temp_store_modes() {
	assert_eq!(TempStore::Default.as_str(), "DEFAULT");
	assert_eq!(TempStore::File.as_str(), "FILE");
	assert_eq!(TempStore::Memory.as_str(), "MEMORY");
}

#[test]
fn no_constructor_ships_an_unset_pragma() {
	let (in_memory_config, _in_memory_guard) = SqliteConfig::in_memory();
	let (test_config, _test_guard) = SqliteConfig::test();
	let profiles = [
		("new", SqliteConfig::new("scratch.db")),
		("safe", SqliteConfig::safe("scratch.db")),
		("tmpfs", SqliteConfig::tmpfs()),
		("in_memory", in_memory_config),
		("test", test_config),
	];

	for (name, config) in profiles {
		assert!(config.synchronous_mode.is_some(), "{name} must ship a synchronous_mode");
		assert!(config.temp_store.is_some(), "{name} must ship a temp_store");
		assert!(config.cache_size.is_some(), "{name} must ship a cache_size");
		assert!(config.wal_autocheckpoint.is_some(), "{name} must ship a wal_autocheckpoint");
		assert!(config.page_size.is_some(), "{name} must ship a page_size");
		assert!(config.mmap_size.is_some(), "{name} must ship an mmap_size");
	}
}

#[test]
fn test_default_config() {
	let config = SqliteConfig::default();
	assert_eq!(config.path, DbPath::File(PathBuf::from("reifydb.db")));
	assert_eq!(config.synchronous_mode, Some(SynchronousMode::Normal));
	assert_eq!(config.temp_store, Some(TempStore::Memory));
}

#[test]
fn test_safe_config() {
	temp_dir(|db_path| {
		let db_file = db_path.join("safe.reifydb");
		let config = SqliteConfig::safe(&db_file);

		assert_eq!(config.path, DbPath::File(db_file));
		assert_eq!(config.synchronous_mode, Some(SynchronousMode::Full));
		assert_eq!(config.temp_store, Some(TempStore::File));
		Ok(())
	})
	.expect("test failed");
}

#[test]
fn test_tmpfs_config() {
	let config = SqliteConfig::tmpfs();

	match config.path {
		DbPath::Tmpfs(path) => {
			assert!(path.to_string_lossy().starts_with("/tmp/reifydb_"));
			assert!(path.to_string_lossy().ends_with(".db"));
		}
		_ => panic!("Expected DbPath::Tmpfs variant"),
	}

	assert_eq!(config.synchronous_mode, Some(SynchronousMode::Off));
	assert_eq!(config.temp_store, Some(TempStore::Memory));
	assert_eq!(config.cache_size, Some(ByteSize::from_kib(2000)));
	assert_eq!(config.wal_autocheckpoint, Some(10000));
}

#[test]
fn test_config_chaining() {
	temp_dir(|db_path| {
		let db_file = db_path.join("chain.reifydb");

		let config = SqliteConfig::new(&db_file)
			.synchronous_mode(SynchronousMode::Extra)
			.temp_store(TempStore::File)
			.flags(OpenFlags::new().read_write(false).create(false).shared_cache(true));

		assert_eq!(config.synchronous_mode, Some(SynchronousMode::Extra));
		assert_eq!(config.temp_store, Some(TempStore::File));
		assert!(!config.flags.read_write);
		assert!(!config.flags.create);
		assert!(config.flags.shared_cache);
		Ok(())
	})
	.expect("test failed");
}

#[test]
fn test_open_flags_mutex_exclusivity() {
	let flags = OpenFlags::new().full_mutex(true);
	assert!(flags.full_mutex);
	assert!(!flags.no_mutex);

	let flags = OpenFlags::new().no_mutex(true);
	assert!(!flags.full_mutex);
	assert!(flags.no_mutex);
}

#[test]
fn test_open_flags_cache_exclusivity() {
	let flags = OpenFlags::new().shared_cache(true);
	assert!(flags.shared_cache);
	assert!(!flags.private_cache);

	let flags = OpenFlags::new().private_cache(true);
	assert!(!flags.shared_cache);
	assert!(flags.private_cache);
}

#[test]
fn test_open_flags_all_combinations() {
	let flags = OpenFlags::new().read_write(true).create(true).full_mutex(true).shared_cache(true).uri(true);

	assert!(flags.read_write);
	assert!(flags.create);
	assert!(flags.full_mutex);
	assert!(!flags.no_mutex);
	assert!(flags.shared_cache);
	assert!(!flags.private_cache);
	assert!(flags.uri);
}

#[test]
fn test_path_handling() {
	temp_dir(|db_path| {
		let file_path = db_path.join("test.reifydb");
		let config = SqliteConfig::new(&file_path);
		assert_eq!(config.path, DbPath::File(file_path));

		let config = SqliteConfig::new(db_path);
		assert_eq!(config.path, DbPath::File(db_path.to_path_buf()));
		Ok(())
	})
	.expect("test failed");
}
