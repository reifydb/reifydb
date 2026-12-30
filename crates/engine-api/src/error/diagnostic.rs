// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic},
	fragment::Fragment,
};

use crate::error::EngineError;

impl IntoDiagnostic for EngineError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			EngineError::BulkInsertColumnNotFound {
				fragment,
				table_name,
				column,
			} => Diagnostic {
				code: "BI_001".to_string(),
				rql: None,
				message: format!("column `{}` not found in `{}`", column, table_name),
				column: None,
				fragment,
				label: Some("unknown column".to_string()),
				help: Some("check that the column name matches the shape".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			EngineError::BulkInsertTooManyValues {
				fragment,
				expected,
				actual,
			} => Diagnostic {
				code: "BI_003".to_string(),
				rql: None,
				message: format!("too many values: expected {} columns, got {}", expected, actual),
				column: None,
				fragment,
				label: Some("value count mismatch".to_string()),
				help: Some("ensure the number of values matches the column count".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			EngineError::MissingRowNumberColumn => Diagnostic {
				code: "ENG_003".to_string(),
				rql: None,
				message: "Result set must have a __ROW__ID__ column for UPDATE operations".to_string(),
				column: None,
				fragment: Fragment::None,
				label: Some("missing required column".to_string()),
				help: Some("Ensure the query includes the encoded ID in the result set".to_string()),
				notes: vec!["UPDATE operations require encoded identifiers to locate existing rows"
					.to_string()],
				cause: None,
				operator_chain: None,
			},
			EngineError::AssertionFailed {
				fragment,
				message,
				expression,
			} => {
				let base_msg = if !message.is_empty() {
					message.clone()
				} else if let Some(ref expr) = expression {
					format!("assertion failed: {}", expr)
				} else {
					"assertion failed".to_string()
				};
				let label = expression
					.as_ref()
					.map(|expr| format!("this expression is false: {}", expr))
					.or_else(|| Some("assertion failed".to_string()));
				Diagnostic {
					code: "ASSERT".to_string(),
					rql: None,
					message: base_msg,
					fragment,
					label,
					help: None,
					notes: vec![],
					column: None,
					cause: None,
					operator_chain: None,
				}
			}
			EngineError::NoneNotAllowed {
				fragment,
				column,
				column_type,
			} => Diagnostic {
				code: "CONSTRAINT_007".to_string(),
				rql: None,
				message: format!(
					"Cannot insert none into non-optional column {} of type {}. Declare the column as Option({}) to allow none values.",
					column, column_type, column_type
				),
				column: None,
				fragment,
				label: Some("constraint violation".to_string()),
				help: Some(format!(
					"The column type is {} which does not accept none. Use Option({}) if the column should be optional.",
					column_type, column_type
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			EngineError::SeriesTagRequired {
				fragment,
				series,
				sumtype,
			} => Diagnostic {
				code: "CONSTRAINT_007".to_string(),
				rql: None,
				message: format!(
					"Cannot insert into series {} without a tag. Every row needs a variant of {}.",
					series, sumtype
				),
				column: None,
				fragment,
				label: Some("constraint violation".to_string()),
				help: Some(format!("Set `tag` to the name of a variant of {}.", sumtype)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			EngineError::UnknownCallable {
				name,
				fragment,
			} => Diagnostic {
				code: "CALLABLE_001".to_string(),
				rql: None,
				message: format!("Unknown callable: {}", name),
				column: None,
				fragment,
				label: Some("unknown callable".to_string()),
				help: Some(
					"Check the name and available functions, procedures, and closures".to_string()
				),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			EngineError::ReturnTypeRequired {
				name,
				reason,
				fragment,
			} => Diagnostic {
				code: "CALLABLE_003".to_string(),
				rql: None,
				message: format!(
					"function `{}` needs a declared return type: its body uses {}, which cannot be typed at compile",
					name, reason
				),
				column: None,
				fragment,
				label: Some(format!("`{}` has no declared return type", name)),
				help: Some(format!("declare the return type of `{}`", name)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			EngineError::ReturnTypeMismatch {
				name,
				declared,
				fragment,
				cause,
			} => Diagnostic {
				code: "CALLABLE_002".to_string(),
				rql: None,
				message: format!(
					"function `{}` returned a value that cannot be cast to its declared return type {}",
					name, declared
				),
				column: None,
				fragment,
				label: Some(format!("`{}` must return {}", name, declared)),
				help: Some(format!(
					"return a value that fits {} from `{}`, or change its declared return type",
					declared, name
				)),
				notes: vec![],
				cause: Some(cause),
				operator_chain: None,
			},
			EngineError::GeneratorNotFound {
				name,
				fragment,
			} => Diagnostic {
				code: "FUNCTION_010".to_string(),
				rql: None,
				message: format!("Generator function '{}' not found", name),
				column: None,
				fragment,
				label: Some("unknown generator function".to_string()),
				help: Some("Check the generator function name and ensure it is registered".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			EngineError::MissingPartitionAddress {
				object,
				operation,
			} => Diagnostic {
				code: "PART_001".to_string(),
				rql: None,
				message: format!(
					"cannot locate partitioned rows for {} on object {}: query object carries no partition address",
					operation, object
				),
				column: None,
				fragment: Fragment::None,
				label: Some("missing partition address".to_string()),
				help: Some(
					"the query must carry the row's partition alongside its row number; rewrite the query so the partitioned source's columns flow through unmodified"
						.to_string(),
				),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			EngineError::TimePopulatorMissing {
				object,
				column,
			} => Diagnostic {
				code: "TIME_001".to_string(),
				rql: None,
				message: format!(
					"`{}` declares `{}` as its #time populator but has no such column",
					object, column
				),
				column: None,
				fragment: Fragment::None,
				label: Some("declared populator does not exist".to_string()),
				help: Some(
					"the populator must name one of the object's own columns; correct the `ts` key in the object's WITH clause"
						.to_string(),
				),
				notes: vec![
					"definition-time validation rejects a populator naming an absent column, so reaching this means the object was stored with a populator it does not have"
						.to_string(),
				],
				cause: None,
				operator_chain: None,
			},

			EngineError::TimePopulatorNotDateTime {
				object,
				column,
				found,
			} => Diagnostic {
				code: "TIME_002".to_string(),
				rql: None,
				message: format!(
					"`{}.{}` is the declared #time populator but holds {} on this row",
					object, column, found
				),
				column: None,
				fragment: Fragment::None,
				label: Some("populator is not a non-none DateTime".to_string()),
				help: Some(
					"every row of an event-time object must carry a non-none DateTime in its populator column"
						.to_string(),
				),
				notes: vec![
					"#time is substrate-owned and cannot fall back to the write clock; silently substituting arrival time would date a replayed row to now"
						.to_string(),
				],
				cause: None,
				operator_chain: None,
			},

			EngineError::SeriesTagImmutable {
				series,
				fragment,
			} => Diagnostic {
				code: "UPDATE_004".to_string(),
				rql: None,
				message: format!(
					"cannot update the tag of series `{}`: the tag is part of the row key",
					series
				),
				column: None,
				fragment,
				label: Some("`tag` cannot be updated".to_string()),
				help: Some("delete the row and insert it again with the new tag".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			EngineError::SeriesKeyImmutable {
				series,
				column,
				fragment,
			} => Diagnostic {
				code: "UPDATE_005".to_string(),
				rql: None,
				message: format!(
					"cannot update the key column `{}` of series `{}`: the key is part of the row key",
					column, series
				),
				column: None,
				fragment,
				label: Some(format!("`{}` cannot be updated", column)),
				help: Some("delete the row and insert it again with the new key".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			EngineError::EventTimeImmutable {
				kind,
				object,
				column,
				fragment,
			} => Diagnostic {
				code: "UPDATE_006".to_string(),
				rql: None,
				message: format!(
					"cannot update the event-time column `{}` of {} `{}`: event time is immutable",
					column, kind, object
				),
				column: None,
				fragment,
				label: Some(format!("`{}` cannot be updated", column)),
				help: Some("delete the row and insert it again with the new time".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			EngineError::SeriesKeyOutOfRange {
				column,
				value,
				fragment,
			} => Diagnostic {
				code: "SERIES_001".to_string(),
				rql: None,
				message: format!("series key column `{}` cannot store {}", column, value),
				column: None,
				fragment,
				label: Some("key out of range".to_string()),
				help: Some(format!("a series key must be between 0 and {}", u64::MAX)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			EngineError::SeriesKeyChangedByHook {
				series,
				column,
			} => Diagnostic {
				code: "SERIES_002".to_string(),
				rql: None,
				message: format!(
					"series key column `{}` of series `{}` changed by a pre-insert hook",
					column, series
				),
				column: None,
				fragment: Fragment::None,
				label: Some("series key changed by hook".to_string()),
				help: Some(format!(
					"the key `{}` of series `{}` is part of the row key, which is built before pre-insert hooks run, so a hook must not change it",
					column, series
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			EngineError::SeriesKeyPartitionNeedsKey {
				series,
				column,
				fragment,
			} => Diagnostic {
				code: "SERIES_003".to_string(),
				rql: None,
				message: format!(
					"series `{}` is partitioned by its key `{}`, so an insert must give the key",
					series, column
				),
				column: None,
				fragment,
				label: Some("key not given".to_string()),
				help: Some(format!(
					"an integer key is generated as the next key of its partition, and the partition of `{}` is made of the key itself; give `{}` on every row",
					series, column
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			EngineError::SeriesRowSealed {
				series,
				column,
				key,
			} => Diagnostic {
				code: "SERIES_004".to_string(),
				rql: None,
				message: format!("row `{}` = {} of series `{}` is sealed", column, key, series),
				column: None,
				fragment: Fragment::None,
				label: Some("sealed row".to_string()),
				help: Some(
					"sealed rows are read-only; narrow the filter to rows newer than the seal".to_string(),
				),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			EngineError::TakeLimitInvalid {
				name,
			} => Diagnostic {
				code: "QUERY_019".to_string(),
				rql: None,
				message: format!("take needs a whole number of zero or more in `${}`", name),
				column: None,
				fragment: Fragment::None,
				label: Some("not a row count".to_string()),
				help: Some(format!("give the number of rows to take, e.g. let ${} = 10", name)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			EngineError::CallDepthExceeded {
				max,
			} => Diagnostic {
				code: "CALLABLE_005".to_string(),
				rql: None,
				message: format!("Max call depth ({}) exceeded", max),
				column: None,
				fragment: Fragment::None,
				label: Some("call depth exceeded".to_string()),
				help: Some(format!(
					"more than {} calls wait for each other; make the chain of functions and procedures shorter",
					max
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			EngineError::DispatchDepthExceeded {
				max,
				variant,
			} => Diagnostic {
				code: "DISPATCH_001".to_string(),
				rql: None,
				message: format!("Max dispatch depth ({}) exceeded for event variant '{}'", max, variant),
				column: None,
				fragment: Fragment::None,
				label: Some("dispatch depth exceeded".to_string()),
				help: Some(format!(
					"handlers dispatched events more than {} levels deep; check for a handler that dispatches its own event",
					max
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
		}
	}
}
