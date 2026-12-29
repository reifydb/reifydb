// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashSet,
	env, fs,
	panic::{self, AssertUnwindSafe},
	path::{Path, PathBuf},
	process,
	sync::atomic::{AtomicUsize, Ordering},
	thread,
};

const RAW_KEYWORDS: &[&str] = &[
	"abstract", "as", "async", "await", "become", "box", "break", "const", "continue", "do", "dyn", "else", "enum",
	"extern", "false", "final", "fn", "for", "gen", "if", "impl", "in", "let", "loop", "macro", "match", "mod",
	"move", "mut", "override", "priv", "pub", "ref", "return", "static", "struct", "trait", "true", "try", "type",
	"typeof", "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
];

pub struct Group {
	pub module: &'static str,
	pub dir: &'static str,
	pub run: fn(&Path),
}

struct Case {
	name: String,
	run: fn(&Path),
	path: PathBuf,
}

fn ident(name: &str) -> String {
	let clean: String = name
		.chars()
		.map(|c| match c.is_alphanumeric() || c == '_' {
			true => c,
			false => '_',
		})
		.collect();
	let first = clean.chars().next().expect("a test path has an empty name");
	if !(first.is_alphabetic()) {
		return format!("test_{clean}");
	}
	match RAW_KEYWORDS.contains(&clean.as_str()) {
		true => format!("r#{clean}"),
		false => clean,
	}
}

fn unique(name: String, taken: &mut HashSet<String>) -> String {
	if taken.insert(name.clone()) {
		return name;
	}
	for i in 2.. {
		let next = format!("{name}_{i}");
		if taken.insert(next.clone()) {
			return next;
		}
	}
	unreachable!()
}

struct Level {
	folders: Vec<(String, PathBuf)>,
	files: Vec<(String, PathBuf)>,
}

fn level(dir: &Path) -> Level {
	let mut folders = Vec::new();
	let mut files = Vec::new();
	let entries =
		fs::read_dir(dir).unwrap_or_else(|err| panic!("cannot read test folder {}: {err}", dir.display()));
	for entry in entries {
		let path =
			entry.unwrap_or_else(|err| panic!("cannot read test folder {}: {err}", dir.display())).path();
		match path.is_dir() {
			true => folders.push(path),
			false => files.push(path),
		}
	}
	folders.sort();
	files.sort();
	let mut taken = HashSet::new();
	let folders = folders
		.into_iter()
		.map(|path| (unique(ident(path.file_name().unwrap().to_str().unwrap()), &mut taken), path))
		.collect();
	let mut taken = HashSet::new();
	let files = files
		.into_iter()
		.map(|path| (unique(ident(path.file_stem().unwrap().to_str().unwrap()), &mut taken), path))
		.collect();
	Level {
		folders,
		files,
	}
}

fn collect(prefix: &str, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
	let here = level(dir);
	for (name, path) in here.folders {
		collect(&format!("{prefix}::{name}"), &path, out);
	}
	for (name, path) in here.files {
		out.push((format!("{prefix}::{name}"), path));
	}
}

fn resolve(dir: &Path, rest: &str) -> Option<PathBuf> {
	let here = level(dir);
	match rest.split_once("::") {
		Some((head, tail)) => {
			let (_, path) = here.folders.into_iter().find(|(name, _)| name == head)?;
			resolve(&path, tail)
		}
		None => here.files.into_iter().find(|(name, _)| name == rest).map(|(_, path)| path),
	}
}

fn find(groups: &[Group], name: &str) -> Option<Case> {
	groups.iter().find_map(|group| {
		let rest = name.strip_prefix(group.module)?.strip_prefix("::")?;
		resolve(Path::new(group.dir), rest).map(|path| Case {
			name: name.to_string(),
			run: group.run,
			path,
		})
	})
}

fn all(groups: &[Group]) -> Vec<Case> {
	let mut tests = Vec::new();
	for group in groups {
		let mut found = Vec::new();
		collect(group.module, Path::new(group.dir), &mut found);
		tests.extend(found.into_iter().map(|(name, path)| Case {
			name,
			run: group.run,
			path,
		}));
	}
	tests.sort_by(|a, b| a.name.cmp(&b.name));
	tests
}

fn passes(run: fn(&Path), path: &Path) -> bool {
	panic::catch_unwind(AssertUnwindSafe(|| run(path))).is_ok()
}

pub fn main(groups: &[Group]) -> ! {
	let mut list = false;
	let mut exact = false;
	let mut ignored = false;
	let mut filters = Vec::new();
	let mut threads = thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
	let mut args = env::args().skip(1);
	while let Some(arg) = args.next() {
		match arg.as_str() {
			"--list" => list = true,
			"--exact" => exact = true,
			"--ignored" => ignored = true,
			"--test-threads" => {
				let value = args.next().expect("--test-threads needs a number");
				threads = value.parse().expect("--test-threads needs a number");
			}
			"--format" | "--color" | "-Z" => {
				args.next();
			}
			other if other.starts_with("--test-threads=") => {
				threads = other["--test-threads=".len()..]
					.parse()
					.expect("--test-threads needs a number");
			}
			other if other.starts_with('-') => {}
			other => filters.push(other.to_string()),
		}
	}

	if list {
		if !ignored {
			for case in all(groups) {
				println!("{}: test", case.name);
			}
		}
		process::exit(0);
	}
	if ignored {
		process::exit(0);
	}

	let tests: Vec<Case> = match exact {
		true => filters
			.iter()
			.map(|name| {
				find(groups, name).unwrap_or_else(|| {
					eprintln!("no test named {name}");
					process::exit(101)
				})
			})
			.collect(),
		false => all(groups)
			.into_iter()
			.filter(|case| {
				filters.is_empty() || filters.iter().any(|filter| case.name.contains(filter.as_str()))
			})
			.collect(),
	};
	println!("\nrunning {} tests", tests.len());
	let next = AtomicUsize::new(0);
	let failed = AtomicUsize::new(0);
	let workers = threads.clamp(1, tests.len().max(1));
	thread::scope(|scope| {
		for _ in 0..workers {
			scope.spawn(|| {
				loop {
					let index = next.fetch_add(1, Ordering::Relaxed);
					let Some(case) = tests.get(index) else {
						return;
					};
					let name = &case.name;
					match passes(case.run, &case.path) {
						true => println!("test {name} ... ok"),
						false => {
							failed.fetch_add(1, Ordering::Relaxed);
							println!("test {name} ... FAILED");
						}
					}
				}
			});
		}
	});
	let failed = failed.load(Ordering::Relaxed);
	println!(
		"\ntest result: {}. {} passed; {failed} failed; 0 ignored; 0 measured; 0 filtered out",
		match failed {
			0 => "ok",
			_ => "FAILED",
		},
		tests.len() - failed
	);
	process::exit(match failed {
		0 => 0,
		_ => 101,
	});
}
