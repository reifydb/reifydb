// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment, value::value_type::ValueType};

use crate::error::kind::CatalogObjectKind;

pub(crate) fn column_already_exists(
	kind: CatalogObjectKind,
	namespace: String,
	name: String,
	column: String,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_107".to_string(),
		rql: None,
		message: format!("column `{}` already exists in {} `{}::{}`", column, kind, namespace, name),
		fragment,
		label: Some("duplicate column definition".to_string()),
		help: Some("choose a different column name or drop the existing one first".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn dictionary_type_mismatch(
	column: String,
	column_type: ValueType,
	dictionary: String,
	dictionary_value_type: ValueType,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_008".to_string(),
		rql: None,
		message: format!(
			"column `{}` type `{}` does not match dictionary `{}` value type `{}`",
			column, column_type, dictionary, dictionary_value_type
		),
		fragment,
		label: Some("type mismatch".to_string()),
		help: Some(format!(
			"change the column type to `{}` to match the dictionary value type",
			dictionary_value_type
		)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn dictionary_type_unsupported(dictionary: String, ty: ValueType, fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "CA_099".to_string(),
			rql: None,
			message: format!("dictionary `{}` does not support type `{}`", dictionary, ty),
			fragment,
			label: Some("unsupported dictionary type".to_string()),
			help: Some(
				"A digest has no key encoding, so a dictionary can neither store nor be keyed by one; keep digests in a table column"
					.to_string(),
			),
			column: None,
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn dictionary_column_unsupported(column: String, ty: ValueType, fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "CA_106".to_string(),
			rql: None,
			message: format!("column `{}` of type `{}` cannot use a dictionary", column, ty),
			fragment,
			label: Some("unsupported dictionary column type".to_string()),
			help: Some(
				"A decimal column stores its precision and scale where a dictionary column stores its dictionary, so it cannot carry both; keep decimals in a plain column"
					.to_string(),
			),
			column: None,
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn auto_increment_invalid_type(column: String, ty: ValueType, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_109".to_string(),
		rql: None,
		message: format!("auto increment is not supported for type `{}`", ty),
		fragment,
		label: Some("invalid auto increment usage".to_string()),
		help: Some(format!(
			"auto increment is only supported for integer types (int8-16, uint8-16), column `{}` has type `{}`",
			column, ty
		)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn column_property_already_exists(policy: String, column: String) -> Diagnostic {
	Diagnostic {
		code: "CA_110".to_string(),
		rql: None,
		message: format!("policy `{:?}` already exists for column `{}`", policy, column),
		fragment: Fragment::None,
		label: Some("duplicate column policy".to_string()),
		help: Some("remove the existing policy first".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn primary_key_empty(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_020".to_string(),
		rql: None,
		message: "primary key must contain at least one column".to_string(),
		fragment,
		label: Some("empty primary key definition".to_string()),
		help: Some("specify at least one column for the primary key".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn primary_key_already_exists(
	namespace: String,
	table: String,
	columns: Vec<String>,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_156".to_string(),
		rql: None,
		message: format!(
			"table `{}::{}` already has the primary key `{}`",
			namespace,
			table,
			columns.join("`, `")
		),
		fragment,
		label: Some("this table has a primary key".to_string()),
		help: Some(format!("drop it first with `drop primary key on {}::{}`", namespace, table)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn primary_key_not_found(namespace: String, table: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_157".to_string(),
		rql: None,
		message: format!("table `{}::{}` has no primary key", namespace, table),
		fragment,
		label: Some("no primary key to drop".to_string()),
		help: Some("use `drop primary key if exists on` when the key may be missing".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn primary_key_column_not_found(fragment: Fragment, column_id: u64) -> Diagnostic {
	Diagnostic {
		code: "CA_021".to_string(),
		rql: None,
		message: format!("column with ID {} not found for primary key", column_id),
		fragment,
		label: Some("invalid column reference in primary key".to_string()),
		help: Some("ensure all columns referenced in the primary key exist in the table or view".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn column_not_found(
	kind: CatalogObjectKind,
	namespace: String,
	name: String,
	column: String,
	fragment: Fragment,
) -> Diagnostic {
	let kind_str = match kind {
		CatalogObjectKind::Table => "table",
		CatalogObjectKind::View => "view",
		_ => "object",
	};
	Diagnostic {
		code: "CA_039".to_string(),
		rql: None,
		message: format!("column `{}` not found in {} `{}`.`{}`", column, kind_str, namespace, name),
		fragment,
		label: Some("unknown column reference".to_string()),
		help: Some("ensure the column exists in the table".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn dictionary_value_type_optional(dictionary: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_142".to_string(),
		rql: None,
		message: format!("dictionary `{}` value type cannot be optional", dictionary),
		fragment,
		label: Some("optional dictionary value type".to_string()),
		help: Some("a dictionary never stores none; declare the value type bare and make the using column optional instead".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn dictionary_id_type_optional(dictionary: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_143".to_string(),
		rql: None,
		message: format!("dictionary `{}` id type cannot be optional", dictionary),
		fragment,
		label: Some("optional dictionary id type".to_string()),
		help: Some("every dictionary entry has an id; declare the id type bare".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn dictionary_id_type_unsupported(dictionary: String, ty: ValueType, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_150".to_string(),
		rql: None,
		message: format!("dictionary `{}` id type must be an unsigned integer, got `{}`", dictionary, ty),
		fragment,
		label: Some("unsupported dictionary id type".to_string()),
		help: Some("use Uint8, Uint16, Uint32, Uint64 or Uint128 as the id type".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn required_column_on_rows(
	namespace: String,
	table: String,
	column: String,
	ty: ValueType,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_151".to_string(),
		rql: None,
		message: format!(
			"column `{}` is required, but table `{}::{}` already holds rows that have no value for it",
			column, namespace, table
		),
		fragment,
		label: Some("required column on a table with rows".to_string()),
		help: Some(format!("declare the column as Option({})", ty)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn table_not_partitioned(namespace: String, table: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_152".to_string(),
		rql: None,
		message: format!("table `{}::{}` is not partitioned", namespace, table),
		fragment,
		label: Some("this table has no partitions".to_string()),
		help: Some("create the table with `with { partition: { by: { column } } }` or delete the rows with a filter".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn partition_columns_mismatch(
	namespace: String,
	table: String,
	columns: Vec<String>,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_153".to_string(),
		rql: None,
		message: format!(
			"a partition of table `{}::{}` is named by `{}`",
			namespace,
			table,
			columns.join("`, `")
		),
		fragment,
		label: Some("partition columns do not match".to_string()),
		help: Some("give every partition column exactly one value and no other column".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn partition_column_type_unsupported(column: String, ty: ValueType, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_154".to_string(),
		rql: None,
		message: format!("a partition cannot be named by column `{}` of type `{}`", column, ty),
		fragment,
		label: Some("unsupported partition column type".to_string()),
		help: Some(
			"only partitions by utf8 columns can be dropped or truncated; delete the rows with a filter"
				.to_string(),
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn table_alter_in_use(
	namespace: String,
	table: String,
	dependents: String,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_155".to_string(),
		rql: None,
		message: format!(
			"cannot alter the columns of table `{}::{}` because it is read by: {}",
			namespace, table, dependents
		),
		fragment,
		label: Some("table is read by a view".to_string()),
		help: Some(
			"drop the views and durable subscriptions that read the table, alter it, and create them again"
				.to_string(),
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn enum_column_unsupported(
	owner: CatalogObjectKind,
	column: String,
	sumtype: String,
	optional: bool,
	fragment: Fragment,
) -> Diagnostic {
	let number = if optional {
		"Option(uint8)"
	} else {
		"uint8"
	};
	let help = match owner {
		CatalogObjectKind::Series => {
			format!("a series holds one enum, declare it with `WITH {{ tag: {} }}`", sumtype)
		}
		CatalogObjectKind::Queue => format!("store the name of the variant, declare `{}: utf8`", column),
		_ => format!("carry the enum as its number, declare `{}_tag: {}`", column, number),
	};
	Diagnostic {
		code: "CA_156".to_string(),
		rql: None,
		message: format!(
			"column `{}` has the enum type `{}`, which a {} does not support",
			column, sumtype, owner
		),
		fragment,
		label: Some("enum column not supported here".to_string()),
		help: Some(help),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn enum_column_on_existing_table(column: String, sumtype: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_157".to_string(),
		rql: None,
		message: format!(
			"column `{}` has the enum type `{}`, which cannot be added to an existing table",
			column, sumtype
		),
		fragment,
		label: Some("enum column on an existing table".to_string()),
		help: Some("create a new table with this column and copy the rows".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
