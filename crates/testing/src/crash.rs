// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	env,
	ffi::OsStr,
	io::{BufRead, BufReader, Read, stdin},
	process::{Command, Stdio, abort},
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
			return LifeEnd::Killed;
		}
		out.push(line);
	}
	let status = life.wait().expect("the first life ends");
	assert!(status.success(), "the first life must end by the kill or cleanly, got {status}: {out:?}");
	assert!(!out.iter().any(|line| line == "running 0 tests"), "the first life ran no test: {out:?}");
	LifeEnd::Finished
}
