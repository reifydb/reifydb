// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod rule;
mod walk;

use std::{
	collections::BTreeMap,
	env,
	error::Error,
	fs,
	path::{Path, PathBuf},
	process::ExitCode,
	sync::{
		atomic::{AtomicUsize, Ordering},
		mpsc::{self, Receiver, Sender},
	},
	thread,
};

use crate::rule::Breach;

type Checked = (usize, Result<Vec<String>, String>);

struct Root(PathBuf);

struct Totals {
	violations: usize,
	files: usize,
}

#[derive(Clone, Copy)]
struct Pool<'run> {
	root: &'run Root,
	paths: &'run [PathBuf],
	next: &'run AtomicUsize,
}

struct Printer<'run> {
	root: &'run Root,
	paths: &'run [PathBuf],
	waiting: BTreeMap<usize, Vec<String>>,
	due: usize,
	totals: Totals,
}

fn main() -> ExitCode {
	match run() {
		Ok(code) => code,
		Err(error) => panic!("tidy failed: {error}"),
	}
}

fn run() -> Result<ExitCode, Box<dyn Error>> {
	let directory = env::current_dir()?;
	let root = Root(directory);
	let Some(paths) = run_paths(&root.0)? else {
		return run_usage();
	};
	let totals = run_check(&root, &paths)?;
	let code = run_summary(&totals);
	Ok(code)
}

fn run_usage() -> Result<ExitCode, Box<dyn Error>> {
	eprintln!("usage: reifydb-tidy [changed]");
	Ok(ExitCode::from(2))
}

fn run_paths(root: &Path) -> Result<Option<Vec<PathBuf>>, Box<dyn Error>> {
	match env::args().nth(1).as_deref() {
		None => Ok(Some(walk::all(root)?)),
		Some("changed") => Ok(Some(walk::changed(root)?)),
		Some(_) => Ok(None),
	}
}

fn run_check(root: &Root, paths: &[PathBuf]) -> Result<Totals, Box<dyn Error>> {
	let workers = thread::available_parallelism()?.get();
	let next = AtomicUsize::new(0);
	let pool = Pool {
		root,
		paths,
		next: &next,
	};
	let (sender, receiver) = mpsc::channel();
	thread::scope(|scope| {
		for _ in 0..workers {
			let sender = sender.clone();
			scope.spawn(move || pool.work(sender));
		}
		drop(sender);
		pool.print(receiver)
	})
}

impl Pool<'_> {
	fn work(self, sender: Sender<Checked>) -> Option<()> {
		loop {
			self.claim(&sender)?;
		}
	}

	fn claim(self, sender: &Sender<Checked>) -> Option<()> {
		let index = self.next.fetch_add(1, Ordering::Relaxed);
		let path = self.paths.get(index)?;
		let checked = run_check_worker_file(self.root, path);
		let sent = sender.send((index, checked));
		sent.ok()
	}

	fn print(self, receiver: Receiver<Checked>) -> Result<Totals, Box<dyn Error>> {
		let waiting = BTreeMap::new();
		let totals = Totals {
			violations: 0,
			files: 0,
		};
		let mut printer = Printer {
			root: self.root,
			paths: self.paths,
			waiting,
			due: 0,
			totals,
		};
		for (index, checked) in receiver {
			printer.take(index, checked)?;
		}
		Ok(printer.totals)
	}
}

fn run_check_worker_file(root: &Root, path: &Path) -> Result<Vec<String>, String> {
	let shown = root.relative(path);
	let text = fs::read_to_string(path).map_err(|error| format!("{shown}: {error}"))?;
	let breaches = rule::check(Path::new(&shown), &text).map_err(|error| format!("{shown}: {error}"))?;
	Ok(breaches.iter().map(run_check_worker_file_line).collect())
}

fn run_check_worker_file_line(breach: &Breach) -> String {
	match &breach.function {
		Some(function) => format!("  {} :{} {function}", breach.rule, breach.line.number()),
		None => format!("  {} :{}", breach.rule, breach.line.number()),
	}
}

impl Printer<'_> {
	fn take(&mut self, index: usize, checked: Result<Vec<String>, String>) -> Result<(), String> {
		let lines = checked?;
		self.waiting.insert(index, lines);
		while let Some((due, lines)) = self.take_due() {
			self.print(due, &lines);
		}
		Ok(())
	}

	fn take_due(&mut self) -> Option<(usize, Vec<String>)> {
		let due = self.due;
		let lines = self.waiting.remove(&due)?;
		self.due += 1;
		Some((due, lines))
	}

	fn print(&mut self, due: usize, lines: &[String]) {
		let path = &self.paths[due];
		let shown = self.root.relative(path);
		run_check_print_file(&shown, lines, &mut self.totals);
	}
}

fn run_check_print_file(shown: &str, lines: &[String], totals: &mut Totals) {
	if lines.is_empty() {
		return;
	}
	println!("{shown}");
	for line in lines {
		println!("{line}");
	}
	totals.violations += lines.len();
	totals.files += 1;
}

impl Totals {
	fn is_clean(&self) -> bool {
		self.violations == 0
	}
}

impl Root {
	fn relative(&self, path: &Path) -> String {
		path.strip_prefix(&self.0).unwrap_or(path).display().to_string()
	}
}

fn run_summary(totals: &Totals) -> ExitCode {
	if totals.is_clean() {
		println!("tidy: ok");
		return ExitCode::SUCCESS;
	}
	println!("tidy: {} violations in {} files", totals.violations, totals.files);
	ExitCode::FAILURE
}
