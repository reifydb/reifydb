// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::{check, tests::rules};

#[test]
fn an_inline_test_module_breaks_m2_once() {
	// One module is one breach, otherwise a file with fifty tests drowns the report in fifty-one lines.
	let text = "fn scan() {}\n#[cfg(test)]\nmod tests {\n#[test]\nfn first() {}\n#[test]\nfn second() {}\n}";
	let found = check(Path::new("source.rs"), text).unwrap();
	assert_eq!(found.len(), 1);
	assert_eq!((found[0].rule, found[0].line.number()), ("M2", 2));
}

#[test]
fn the_tests_declaration_is_clean_only_as_the_last_item() {
	// The one allowed line must stay allowed, and must never drift up into the middle of the code.
	assert!(rules("fn scan() {}\n#[cfg(test)]\nmod tests;").is_empty());
	assert_eq!(rules("#[cfg(test)]\nmod tests;\nfn scan() {}"), ["M2"]);
}

#[test]
fn every_other_test_only_item_breaks_m2() {
	// M2 allows only a hook that marks a point, so a renamed module or a lone item must never pass.
	assert_eq!(rules("#[cfg(test)]\nmod fixtures;"), ["M2"]);
	assert_eq!(rules("#[cfg(test)]\nmod fixtures { fn store() {} }"), ["M2"]);
	assert_eq!(rules("impl Cache { #[cfg(test)] fn reset(&mut self) {} }"), ["M2"]);
	assert_eq!(rules("#[cfg(test)]\nimpl Cache { fn reset(&mut self) {} }"), ["M2"]);
	assert_eq!(rules("#[test]\nfn scan_runs() {}"), ["M2"]);
	assert_eq!(rules("#[tokio::test]\nasync fn scan_runs() {}"), ["M2"]);
}

#[test]
fn a_test_hook_that_marks_a_point_passes_m2() {
	// A hook sits at an exact point in the code, so moving it to tests.rs is impossible and must pass.
	assert!(rules("fn scan() {\n#[cfg(test)]\ntests::pass();\n}").is_empty());
	assert!(rules("fn scan() {\n#[cfg(test)]\n{\ncount += 1;\n}\n}").is_empty());
	assert!(rules("fn scan() {\n#[cfg(test)]\nlet seen = 0;\n}").is_empty());
	assert!(rules("struct Cache {\n#[cfg(test)]\nhits: usize,\n}").is_empty());
	assert!(rules("fn cache() -> Cache {\nCache {\n#[cfg(test)]\nhits: 0,\n}\n}").is_empty());
}

#[test]
fn a_test_only_trait_item_passes_m2() {
	// A trait item can only live on the trait and its impls, so it must pass like a field.
	assert!(rules("trait Bucket {\n#[cfg(test)]\nfn len(&self) -> usize;\n}").is_empty());
	assert!(rules("impl Bucket for Map {\n#[cfg(test)]\nfn len(&self) -> usize { 0 }\n}").is_empty());
	assert_eq!(rules("impl Map {\n#[cfg(test)]\nfn len(&self) -> usize { 0 }\n}"), ["M2"]);
}

#[test]
fn a_test_only_import_passes_m2() {
	// A hook outside its module's tests reaches them only through an import, so the import must pass.
	assert!(rules("#[cfg(test)]\nuse crate::store::multi::tests;\nfn scan() {}").is_empty());
	assert!(rules("#[cfg(test)]\nuse super::Staged;\nfn scan() {}").is_empty());
	assert_eq!(rules("#[cfg(test)]\nmod fixtures {\n#[cfg(test)]\nuse super::Staged;\n}"), ["M2"]);
}

#[test]
fn a_gate_inside_a_hook_still_breaks_m2() {
	// Only the hook's own gate is free, otherwise a helper hidden in a hook block escapes the rule.
	let text = "fn scan() {\n#[cfg(test)]\n{\n#[cfg(test)]\nfn helper() {}\n}\n}";
	let found = check(Path::new("source.rs"), text).unwrap();
	assert_eq!(found.len(), 1);
	assert_eq!((found[0].rule, found[0].line.number()), ("M2", 4));
}

#[test]
fn a_hook_kind_that_can_move_still_breaks_m2() {
	// Anything a hook calls or holds can live in tests.rs, so it must never pass in the source file.
	assert_eq!(rules("#[cfg(test)]\nstatic LSN: u64 = 0;"), ["M2"]);
	assert_eq!(rules("#[cfg(test)]\nthread_local! { static PASS: u64 = 0; }"), ["M2"]);
	assert_eq!(rules("#[cfg(test)]\ntype Interlock = Box<dyn Fn()>;"), ["M2"]);
	assert_eq!(rules("#[cfg(test)]\nstruct Counts { ranges: usize }"), ["M2"]);
	assert_eq!(rules("#[cfg(test)]\nconst OVERHEAD: usize = 8;"), ["M2"]);
}

#[test]
fn a_compound_test_gate_is_a_test_gate() {
	// A gate that narrows test to a feature or target must be judged like plain test, otherwise it escapes M2.
	assert!(rules("fn scan() {}\n#[cfg(all(test, feature = \"sqlite\"))]\nmod tests;").is_empty());
	assert_eq!(rules("#[cfg(all(test, unix))]\nmod tests;\nfn scan() {}"), ["M2"]);
	let text = "fn scan() {}\n#[cfg(all(test, not(target_arch = \"wasm32\")))]\nmod tests {\n#[test]\nfn first() {}\n#[test]\nfn second() {}\n}";
	let found = check(Path::new("source.rs"), text).unwrap();
	assert_eq!(found.len(), 1);
	assert_eq!((found[0].rule, found[0].line.number()), ("M2", 2));
}

#[test]
fn a_gate_that_is_not_test_passes_m2() {
	// Only test code is banned, so a feature gate or a production-only item must never be flagged.
	assert!(rules("#[cfg(feature = \"wasm\")]\nfn scan() {}").is_empty());
	assert!(rules("#[cfg(not(test))]\nfn scan() {}").is_empty());
	assert!(rules("#[cfg(any(test, feature = \"wasm\"))]\nfn scan() {}").is_empty());
	assert!(rules("#[cfg(all(not(test), unix))]\nfn scan() {}").is_empty());
}

#[test]
fn a_test_file_may_hold_test_code() {
	// The rule is about source files, so the same text under a test path must be clean.
	let text = "#[test]\nfn scan_runs() {}\n#[cfg(test)]\nmod fixtures {}";
	assert!(check(Path::new("crates/store/src/scan/tests.rs"), text).unwrap().is_empty());
	assert!(check(Path::new("crates/store/tests/scan.rs"), text).unwrap().is_empty());
}

#[test]
fn the_test_dylib_line_passes_m2_and_nothing_near_it_does() {
	// Without this line a crate's unit tests link statically, and any wider exception would let test code into
	// source.
	let line = "#[cfg(all(test, reifydb_test_dylib))]\nextern crate reifydb_test_dylib;\nfn scan() {}";
	assert!(rules(line).is_empty());
	assert_eq!(rules("#[cfg(test)]\nextern crate reifydb_test_dylib;\nfn scan() {}"), ["M2"]);
	assert_eq!(rules("#[cfg(all(test, reifydb_test_dylib))]\nextern crate other;\nfn scan() {}"), ["M2"]);
	assert_eq!(rules("#[cfg(all(test, reifydb_test_dylib))]\nfn fixture() {}\nfn scan() {}"), ["M2"]);
	assert_eq!(rules("#[cfg(all(test, reifydb_test_dylib))]\nmod fixtures;\nfn scan() {}"), ["M2"]);
	assert_eq!(rules("#[cfg(all(test, reifydb_test_dylib, unix))]\nextern crate reifydb_test_dylib;"), ["M2"]);
}
