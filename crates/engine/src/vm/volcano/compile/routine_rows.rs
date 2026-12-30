// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::vtable::system::{functions::FunctionRow, generators::GeneratorRow};
use reifydb_routine_abi::{
	Arity, FunctionKind, Generator,
	registry::{FunctionEntry, Routines},
};
use reifydb_value::value::constraint::arg_count::ArgCount;

type ArgCounts = (ArgCount, Option<ArgCount>);

fn arg_counts(arity: Arity) -> ArgCounts {
	match arity {
		Arity::Exact(count) => (ArgCount::new(count), Some(ArgCount::new(count))),
		Arity::Range(min, max) => (ArgCount::new(min), Some(ArgCount::new(max))),
		Arity::AtLeast(count) => (ArgCount::new(count), None),
		Arity::Any => (ArgCount::new(0), None),
	}
}

pub(crate) fn function_rows(routines: &Routines) -> Vec<FunctionRow> {
	let mut rows = Vec::new();
	for entry in routines.list_functions() {
		add_function(&mut rows, &entry);
	}
	sort_functions(&mut rows);
	rows
}

fn add_function(rows: &mut Vec<FunctionRow>, entry: &FunctionEntry) {
	let arity = entry.function.arity();
	let counts = arg_counts(arity);
	push_function_kinds(rows, entry, counts);
}

fn push_function_kinds(rows: &mut Vec<FunctionRow>, entry: &FunctionEntry, (args_min, args_max): ArgCounts) {
	let namespace = entry.name.rsplit_once("::").map(|(ns, _)| ns.to_string());
	let description = entry.function.info().description.clone();
	for kind in entry.function.kinds() {
		rows.push(FunctionRow {
			name: entry.name.clone(),
			namespace: namespace.clone(),
			kind: match kind {
				FunctionKind::Scalar => "scalar",
				FunctionKind::Aggregate => "aggregate",
			},
			args_min,
			args_max,
			description: description.clone(),
			alias_of: entry.alias_of.clone(),
		});
	}
}

fn sort_functions(rows: &mut [FunctionRow]) {
	rows.sort_by(|a, b| a.name.cmp(&b.name).then(a.kind.cmp(b.kind)));
}

pub(crate) fn generator_rows(routines: &Routines) -> Vec<GeneratorRow> {
	let mut rows = Vec::new();
	for (name, generator) in routines.list_generators() {
		add_generator(&mut rows, name, &*generator);
	}
	sort_generators(&mut rows);
	rows
}

fn add_generator(rows: &mut Vec<GeneratorRow>, name: String, generator: &dyn Generator) {
	let arity = generator.arity();
	let counts = arg_counts(arity);
	let row = build_generator_row(name, generator, counts);
	rows.push(row);
}

fn build_generator_row(name: String, generator: &dyn Generator, (args_min, args_max): ArgCounts) -> GeneratorRow {
	GeneratorRow {
		namespace: name.rsplit_once("::").map(|(ns, _)| ns.to_string()),
		description: generator.info().description.clone(),
		name,
		args_min,
		args_max,
	}
}

fn sort_generators(rows: &mut [GeneratorRow]) {
	rows.sort_by(|a, b| a.name.cmp(&b.name));
}
