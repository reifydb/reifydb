// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

pub(crate) fn migration_no_rollback_body(name: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_048".to_string(),
		rql: None,
		message: format!("migration `{}` has no rollback body", name),
		fragment,
		label: Some("no rollback body defined".to_string()),
		help: Some("define a ROLLBACK clause when creating the migration".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn migration_hash_mismatch(
	name: String,
	expected_hex: String,
	actual_hex: String,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
			code: "CA_049".to_string(),
			rql: None,
			message: format!(
				"migration `{}` content has changed since registration: was {}, now {}",
				name, expected_hex, actual_hex
			),
			fragment,
			label: Some("modified migration".to_string()),
			help: Some(
				"applied migrations are immutable; revert the change or register a new migration with a different name"
					.to_string(),
			),
			column: None,
			notes: vec![
				"the registered hash in the catalog does not match the hash of the supplied body+rollback".to_string(),
			],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn ephemeral_procedure_id_collision(first: String, second: String, id: u64) -> Diagnostic {
	Diagnostic {
		code: "CA_098".to_string(),
		rql: None,
		message: format!("ephemeral procedure id collision: `{}` and `{}` both hash to {}", first, second, id),
		fragment: Fragment::None,
		label: Some("duplicate ephemeral procedure id".to_string()),
		help: Some("rename one of the procedures".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn cannot_drop_ephemeral_procedure(kind: String, name: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "CA_113".to_string(),
			rql: None,
			message: format!(
				"cannot drop {} procedure `{}`: in-process/extern-C/extern-wasm procedures are managed by the runtime registry, not DDL",
				kind, name
			),
			fragment,
			label: Some("cannot drop system-managed procedure".to_string()),
			help: Some(
				"in-process, extern-C, and extern-wasm procedures are repopulated on every boot from the runtime registry - remove them from the binary or plugin directory instead"
					.to_string(),
			),
			column: None,
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn cannot_register_persistent_as_ephemeral(kind: String) -> Diagnostic {
	Diagnostic {
			code: "CA_114".to_string(),
			rql: None,
			message: format!(
				"cannot register {} procedure as ephemeral: only InProcess/ExternC/ExternWasm variants are accepted",
				kind
			),
			fragment: Fragment::None,
			label: Some("variant not accepted by ephemeral registrar".to_string()),
			help: Some(
				"persistent Rql/Test procedures must be created via `CREATE PROCEDURE`, not via the ephemeral registrar"
					.to_string(),
			),
			column: None,
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}
