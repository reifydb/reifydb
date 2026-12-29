// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	env,
	ffi::OsStr,
	fs::{read_dir, remove_dir_all, remove_file},
	io::{BufRead, BufReader, Read, stdin},
	path::Path,
	process::{Command, Output, Stdio, abort},
};

const WAITING: &str = "the first life waits for the kill";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifeEnd {
	Killed,
	Finished,
}

pub fn wait_for_kill() -> ! {
	println!("{WAITING}");
	let _ = stdin().read(&mut [0]);
	abort();
}

pub fn run_child(command: &mut Command) -> Output {
	let child = command
		.stdin(Stdio::null())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.spawn()
		.expect("start the child process");
	let pid = child.id();
	let output = child.wait_with_output().expect("the child process ends");
	remove_memory_databases(pid);
	output
}

pub fn run_aborting(test: &str, envs: &[(&str, &OsStr)]) -> Output {
	run_child(
		Command::new(env::current_exe().expect("the test binary path"))
			.args(["--exact", test, "--nocapture"])
			.envs(envs.iter().copied()),
	)
}

pub fn remove_memory_databases(pid: u32) {
	let dir = Path::new("/dev/shm");
	if !dir.is_dir() {
		return;
	}
	let prefix = format!("reifydb_{pid}_");
	for entry in read_dir(dir).expect("list the memory databases") {
		let entry = entry.expect("read a memory database entry");
		if !entry.file_name().to_string_lossy().starts_with(&prefix) {
			continue;
		}
		let path = entry.path();
		let removed = if path.is_dir() {
			remove_dir_all(&path)
		} else {
			remove_file(&path)
		};
		removed.expect("remove a dead child's memory database");
	}
}

pub fn run_life(test: &str, envs: &[(&str, &OsStr)]) -> LifeEnd {
	let mut life = Command::new(env::current_exe().expect("the test binary path"))
		.args(["--exact", test, "--nocapture"])
		.envs(envs.iter().copied())
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.spawn()
		.expect("start the first life");
	let mut out = Vec::new();
	for line in BufReader::new(life.stdout.take().expect("the output of the first life")).lines() {
		let line = line.expect("the first life prints text");
		if line.contains(WAITING) {
			life.kill().expect("kill the first life");
			life.wait().expect("the first life ends");
			remove_memory_databases(life.id());
			return LifeEnd::Killed;
		}
		out.push(line);
	}
	let status = life.wait().expect("the first life ends");
	assert!(status.success(), "the first life must end by the kill or cleanly, got {status}: {out:?}");
	assert!(!out.iter().any(|line| line == "running 0 tests"), "the first life ran no test: {out:?}");
	LifeEnd::Finished
}
