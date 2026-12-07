// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::Cell,
	collections::HashMap,
	env,
	fmt::{Debug, Write as FmtWrite},
	fs::{File, OpenOptions},
	io::Write,
	mem,
	sync::{Mutex, OnceLock},
};

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::view::group_by::{GroupId, GroupRows};
use reifydb_value::value::{Value, column_view::ColumnView, value_type::ValueType};

use super::{
	Accumulator, Function, LiteralArgument, Prepared, Routine, bridge::group_values, broadcast::row_of,
	context::FunctionContext, error::RoutineError,
};

const VARIABLE: &str = "W4_PARITY_LOG";

const VOLATILE: [&str; 6] = ["clock::now", "date::now", "datetime::now", "time::now", "uuid::v4", "uuid::v7"];

const ROW_CHANGING: [&str; 2] = ["gen::series", "series::generate"];

const SHOWN_MAX: usize = 300;

static LOG: OnceLock<Option<File>> = OnceLock::new();

static DECLARED: OnceLock<Mutex<HashMap<Vec<ValueType>, &'static [ValueType]>>> = OnceLock::new();

fn declared_types(args: &[(FieldRef, ArrayRef)]) -> &'static [ValueType] {
	let mut types = Vec::with_capacity(args.len());
	for column in args {
		match ColumnView::try_from(column) {
			Ok(view) => types.push(view.get_type()),
			Err(_) => return &[],
		}
	}
	let mut known = DECLARED
		.get_or_init(|| Mutex::new(HashMap::new()))
		.lock()
		.unwrap_or_else(|error| panic!("the declared types of the parity run are poisoned: {error}"));
	if let Some(declared) = known.get(types.as_slice()) {
		return declared;
	}
	let declared: &'static [ValueType] = Box::leak(types.clone().into_boxed_slice());
	known.insert(types, declared);
	declared
}

thread_local! {
	static COMPARING: Cell<bool> = const { Cell::new(false) };
}

struct Comparing;

impl Comparing {
	fn enter() -> Option<Self> {
		match COMPARING.replace(true) {
			true => None,
			false => Some(Comparing),
		}
	}
}

impl Drop for Comparing {
	fn drop(&mut self) {
		COMPARING.set(false);
	}
}

fn log() -> Option<&'static File> {
	LOG.get_or_init(|| {
		env::var_os(VARIABLE).map(|path| {
			OpenOptions::new()
				.create(true)
				.append(true)
				.open(&path)
				.unwrap_or_else(|error| panic!("cannot open the parity log {path:?}: {error}"))
		})
	})
	.as_ref()
}

pub(crate) fn call<'a, R: Routine<FunctionContext<'a>> + ?Sized>(
	routine: &R,
	ctx: &mut FunctionContext<'a>,
	args: &[(FieldRef, ArrayRef)],
	result: &Result<(FieldRef, ArrayRef), RoutineError>,
) {
	let Some(log) = log() else {
		return;
	};
	let subject = Subject {
		name: &routine.info().name,
		propagates_options: routine.propagates_options(),
	};
	compare(log, subject, ctx, args, result, |ctx, values| routine.execute_value(ctx, values));
}

pub fn prepared<F: Function + ?Sized>(
	function: &F,
	ctx: &mut FunctionContext<'_>,
	args: &[(FieldRef, ArrayRef)],
	prepared: Option<&Prepared>,
	result: &Result<(FieldRef, ArrayRef), RoutineError>,
) {
	let Some(log) = log() else {
		return;
	};
	let subject = Subject {
		name: &function.info().name,
		propagates_options: function.propagates_options(),
	};
	compare(log, subject, ctx, args, result, |ctx, values| function.execute_prepared_value(ctx, values, prepared));
}

struct Subject<'s> {
	name: &'s str,
	propagates_options: bool,
}

struct Report {
	lines: String,
	compared: usize,
	none_rows: usize,
}

fn compare<'a>(
	log: &File,
	subject: Subject<'_>,
	ctx: &mut FunctionContext<'a>,
	args: &[(FieldRef, ArrayRef)],
	result: &Result<(FieldRef, ArrayRef), RoutineError>,
	per_value: impl FnMut(&mut FunctionContext<'a>, &[Value]) -> Result<Value, RoutineError>,
) {
	let Some(_comparing) = Comparing::enter() else {
		return;
	};
	let mut report = Report {
		lines: String::new(),
		compared: 0,
		none_rows: 0,
	};
	let caller_types = mem::replace(&mut ctx.input_types, declared_types(args));
	let note = rows(&mut report, &subject, ctx, args, result, per_value);
	ctx.input_types = caller_types;
	let mut out = format!(
		"call\t{}\trows={}\tcompared={}\tnone_rows={}\t{note}\n",
		subject.name, ctx.row_count, report.compared, report.none_rows
	);
	out.push_str(&report.lines);
	write(log, out);
}

fn rows<'a>(
	report: &mut Report,
	subject: &Subject<'_>,
	ctx: &mut FunctionContext<'a>,
	args: &[(FieldRef, ArrayRef)],
	result: &Result<(FieldRef, ArrayRef), RoutineError>,
	mut per_value: impl FnMut(&mut FunctionContext<'a>, &[Value]) -> Result<Value, RoutineError>,
) -> &'static str {
	if ROW_CHANGING.contains(&subject.name) {
		return "not compared: the routine changes the row count";
	}
	if VOLATILE.contains(&subject.name) {
		return "not compared: the routine is volatile";
	}
	let row_count = ctx.row_count;
	let mut views = Vec::with_capacity(args.len());
	for column in args {
		match ColumnView::try_from(column) {
			Ok(view) if view.len() == 1 || view.len() == row_count => views.push(view),
			Ok(_) => return "not compared: an argument has neither 1 row nor the row count",
			Err(error) => {
				report.difference(subject, "args", 0, &error, &"not run", &[]);
				return "not compared: an argument column cannot be read";
			}
		}
	}
	let answered = match result {
		Ok(column) => match ColumnView::try_from(column) {
			Ok(view) if view.len() == row_count => Ok(view),
			Ok(_) => return "not compared: the column form changed the row count",
			Err(error) => {
				report.difference(subject, "result", 0, &error, &"not run", &[]);
				return "not compared: the result column cannot be read";
			}
		},
		Err(error) => Err(signature(error)),
	};
	let mut is_error_matched = false;
	for row in 0..row_count {
		let values: Vec<Value> = views.iter().map(|view| view.get_value(row_of(view.len(), row))).collect();
		if subject.propagates_options && values.iter().any(is_none) {
			report.none_rows += 1;
			continue;
		}
		report.compared += 1;
		match (&answered, per_value(ctx, &values)) {
			(Ok(view), Ok(value)) => {
				let expected = view.get_value(row);
				if let Some(kind) = kind_of_difference(&expected, &value) {
					report.difference(subject, kind, row, &expected, &value, &values);
				}
			}
			(Ok(view), Err(error)) => {
				report.difference(
					subject,
					"error",
					row,
					&view.get_value(row),
					&signature(&error),
					&values,
				);
			}
			(Err(expected), Err(error)) => {
				let error = signature(&error);
				if *expected != error {
					report.difference(subject, "error", row, expected, &error, &values);
				}
				is_error_matched = true;
				break;
			}
			(Err(_), Ok(_)) => {}
		}
	}
	if let (Err(expected), false) = (&answered, is_error_matched) {
		report.difference(subject, "error", row_count, expected, &"no row raised an error", &[]);
	}
	"compared"
}

fn is_none(value: &Value) -> bool {
	matches!(value, Value::None { .. })
}

fn kind_of_difference(expected: &Value, value: &Value) -> Option<&'static str> {
	if expected.get_type() != value.get_type() {
		return Some("type");
	}
	if expected != value {
		return Some("value");
	}
	None
}

fn signature(error: &RoutineError) -> String {
	match error {
		RoutineError::Wrapped(inner) => format!("{} {}", inner.0.code, inner.0.message),
		other => other.to_string(),
	}
}

fn shown(value: &dyn Debug) -> String {
	let text = format!("{value:?}").replace(['\n', '\t'], " ");
	match text.char_indices().nth(SHOWN_MAX) {
		Some((end, _)) => format!("{}...", &text[..end]),
		None => text,
	}
}

fn test_id() -> String {
	env::args().collect::<Vec<String>>().join(" ")
}

impl Report {
	fn difference(
		&mut self,
		subject: &Subject<'_>,
		kind: &str,
		row: usize,
		column_form: &dyn Debug,
		value_form: &dyn Debug,
		args: &[Value],
	) {
		writeln!(
			self.lines,
			"diff\t{}\t{kind}\trow={row}\tcolumn={}\tvalue={}\targs={}\ttest={}",
			subject.name,
			shown(column_form),
			shown(value_form),
			shown(&args),
			shown(&test_id())
		)
		.unwrap_or_else(|error| panic!("cannot format a parity line: {error}"));
	}
}

pub fn accumulator<F: Function + ?Sized>(
	function: &F,
	ctx: &mut FunctionContext<'_>,
	literals: &[LiteralArgument],
) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
	let Some(log) = log() else {
		return function.accumulator(ctx, literals);
	};
	let (Some(batch), Some(per_row)) = (function.accumulator(ctx, literals)?, function.accumulator(ctx, literals)?)
	else {
		return Ok(None);
	};
	write(log, format!("accumulator\t{}\tcreated\n", function.info().name));
	Ok(Some(Box::new(Shadowed {
		log,
		name: function.info().name.clone(),
		batch,
		per_row,
		per_row_error: None,
		is_compared: true,
		rows: 0,
	})))
}

fn write(log: &File, text: String) {
	let mut log = log;
	log.write_all(text.as_bytes()).unwrap_or_else(|error| panic!("cannot write the parity log: {error}"));
}

struct Shadowed {
	log: &'static File,
	name: String,
	batch: Box<dyn Accumulator>,
	per_row: Box<dyn Accumulator>,
	per_row_error: Option<String>,
	is_compared: bool,
	rows: usize,
}

impl Shadowed {
	fn difference(&self, kind: &str, batch_form: &dyn Debug, row_form: &dyn Debug) {
		write(
			self.log,
			format!(
				"diff\t{}\t{kind}\trows={}\tbatch={}\tper_row={}\ttest={}\n",
				self.name,
				self.rows,
				shown(batch_form),
				shown(row_form),
				shown(&test_id())
			),
		);
	}

	fn feed_rows(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		let mut views = Vec::with_capacity(args.len());
		for column in args {
			views.push(ColumnView::try_from(column)?);
		}
		let mut rows: Vec<(usize, GroupId)> = groups
			.iter()
			.flat_map(|(group, indices)| indices.iter().map(move |index| (*index, *group)))
			.collect();
		rows.sort_by_key(|(index, _)| *index);
		for (index, group) in rows {
			let values: Vec<Value> = views.iter().map(|view| view.get_value(index)).collect();
			self.rows += 1;
			self.per_row.update_value(group, &values)?;
		}
		Ok(())
	}
}

impl Accumulator for Shadowed {
	fn update(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		if self.is_compared && self.per_row_error.is_none() {
			self.per_row_error = self.feed_rows(args, groups).err().map(|error| signature(&error));
		}
		let batch = self.batch.update(args, groups);
		if self.is_compared {
			match (&batch, &self.per_row_error) {
				(Ok(()), Some(error)) => {
					self.difference("update-error", &"no error", error);
					self.is_compared = false;
				}
				(Err(error), None) => self.difference("update-error", &signature(error), &"no error"),
				(Err(error), Some(per_row)) if signature(error) != *per_row => {
					self.difference("update-error", &signature(error), per_row)
				}
				_ => {}
			}
		}
		batch
	}

	fn finalize(&mut self) -> Result<(Vec<GroupId>, (FieldRef, ArrayRef)), RoutineError> {
		let batch = self.batch.finalize();
		if !self.is_compared || self.per_row_error.is_some() {
			write(
				self.log,
				format!("accumulator\t{}\tfinalized\trows={}\tnot compared\n", self.name, self.rows),
			);
			return batch;
		}
		write(self.log, format!("accumulator\t{}\tfinalized\trows={}\tcompared\n", self.name, self.rows));
		let per_row = self.per_row.finalize_value();
		let batch_values: Result<(ValueType, Vec<(GroupId, Value)>), String> = match &batch {
			Ok((groups, column)) => group_values(self.batch.kind_name(), groups.clone(), column)
				.map_err(|error| signature(&error)),
			Err(error) => Err(signature(error)),
		};
		match (batch_values, per_row.map_err(|error| signature(&error))) {
			(Ok((batch_type, batch_values)), Ok((row_type, row_values))) => {
				if batch_type != row_type {
					self.difference("finalize-type", &batch_type, &row_type);
				}
				if batch_values != row_values {
					self.difference("finalize-value", &batch_values, &row_values);
				}
			}
			(Err(batch_error), Err(row_error)) => {
				if batch_error != row_error {
					self.difference("finalize-error", &batch_error, &row_error);
				}
			}
			(Ok(_), Err(row_error)) => self.difference("finalize-error", &"no error", &row_error),
			(Err(batch_error), Ok(_)) => self.difference("finalize-error", &batch_error, &"no error"),
		}
		batch
	}

	fn heap_size(&self) -> usize {
		self.batch.heap_size()
	}

	fn kind_name(&self) -> &'static str {
		self.batch.kind_name()
	}

	fn retract(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		self.is_compared = false;
		self.batch.retract(args, groups)
	}

	fn update_value(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError> {
		self.is_compared = false;
		self.batch.update_value(gid, args)
	}

	fn finalize_value(&mut self) -> Result<(ValueType, Vec<(GroupId, Value)>), RoutineError> {
		self.is_compared = false;
		self.batch.finalize_value()
	}
}
