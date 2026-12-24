// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::authentication::AuthenticationId;
use reifydb_value::{error::Diagnostic, fragment::Fragment, value::value_type::ValueType};

pub(crate) fn identity_attribute_type_unsupported(
	name: String,
	value_type: ValueType,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_092".to_string(),
		rql: None,
		message: format!("user attribute `{}` has unsupported type `{}`", name, value_type),
		fragment,
		label: Some("unsupported user attribute type".to_string()),
		help: Some("`any` and `digest` types are not supported; a digest has no user attribute encoding"
			.to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn identity_attribute_value_invalid(
	name: String,
	expected: ValueType,
	actual: ValueType,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_094".to_string(),
		rql: None,
		message: format!("user attribute `{}` expects `{}`, got `{}`", name, expected, actual),
		fragment,
		label: Some("invalid user attribute value".to_string()),
		help: Some(format!(
			"the attribute `{}` is of type `{}`; provide a `{}` value or bind a parameter of that type",
			name, expected, expected
		)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn identity_attribute_value_none(name: String, expected: ValueType, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_141".to_string(),
		rql: None,
		message: format!("user attribute `{}` expects `{}`, found none", name, expected),
		fragment,
		label: Some("none for a user attribute".to_string()),
		help: Some(format!(
			"the attribute `{}` is of type `{}`; provide a `{}` value or remove the attribute instead",
			name, expected, expected
		)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn identity_attribute_name_invalid(name: String, reason: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "CA_093".to_string(),
			rql: None,
			message: format!("user attribute name `{}` is not allowed: {}", name, reason),
			fragment,
			label: Some("invalid user attribute name".to_string()),
			help: Some(
				"use a lowercase identifier that is not an RQL keyword and not one of `id`, `name`, `roles`, `kind`"
					.to_string(),
			),
			column: None,
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn identity_kind_invalid(name: String, reason: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "CA_095".to_string(),
			rql: None,
			message: format!("operation on `{}` is not allowed: {}", name, reason),
			fragment,
			label: Some("disallowed for this identity kind".to_string()),
			help: Some(
				"built-in identities (root, system, anonymous) cannot be modified, and the statement must match the identity's kind: use DROP USER for users and DROP SERVICE for services"
					.to_string(),
			),
			column: None,
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn policy_invalid_operation(
	target_type: &'static str,
	operation: String,
	valid: &'static [&'static str],
	policy_name: Option<String>,
) -> Diagnostic {
	let where_clause = match policy_name {
		Some(name) => format!(" in policy `{}`", name),
		None => String::new(),
	};
	let help = if valid.is_empty() {
		format!(
			"{} policies currently have no enforceable operations - remove this policy or add an enforcement call site for it",
			target_type
		)
	} else {
		format!("valid operations for {} policy: {}", target_type, valid.join(", "))
	};
	Diagnostic {
			code: "CA_086".to_string(),
			rql: None,
			message: format!(
				"unknown operation `{}` for {} policy{}",
				operation, target_type, where_clause
			),
			fragment: Fragment::None,
			label: Some("unknown policy operation".to_string()),
			help: Some(help),
			column: None,
			notes: vec![
				"operation names are matched by exact string equality at enforcement time; unknown keys are silently skipped and effectively dead code"
					.to_string(),
			],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn unknown_policy_target_type(text: String) -> Diagnostic {
	Diagnostic {
		code: "CA_145".to_string(),
		rql: None,
		message: format!("unknown policy target type `{}`", text),
		fragment: Fragment::None,
		label: Some("unknown policy target type".to_string()),
		help: Some(
			"a policy targets one of the known object kinds, for example `table` or `durable subscription`"
				.to_string(),
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn authentication_method_properties(method: String, reason: String) -> Diagnostic {
	Diagnostic {
		code: "CA_124".to_string(),
		rql: None,
		message: format!("properties of authentication method '{}' are not valid JSON: {}", method, reason),
		fragment: Fragment::None,
		label: Some("invalid authentication method properties".to_string()),
		help: Some("the catalog row is corrupt; drop and re-create the method".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn authentication_properties(id: AuthenticationId, reason: String) -> Diagnostic {
	Diagnostic {
		code: "CA_127".to_string(),
		rql: None,
		message: format!("properties of authentication '{}' are not valid JSON: {}", id, reason),
		fragment: Fragment::None,
		label: Some("invalid authentication properties".to_string()),
		help: Some("the catalog row is corrupt; drop and re-create the credential".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn authentication_method_not_declared(method: String) -> Diagnostic {
	Diagnostic {
		code: "CA_119".to_string(),
		rql: None,
		message: format!("credential uses authentication method `{}`, which is not declared", method),
		fragment: Fragment::None,
		label: Some("undeclared method".to_string()),
		help: Some(format!(
			"declare it first with `CREATE AUTHENTICATION METHOD {} WITH {{ ttl: ... }}`",
			method
		)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn authentication_method_in_use(method: String, credentials: usize) -> Diagnostic {
	Diagnostic {
		code: "CA_120".to_string(),
		rql: None,
		message: format!("authentication method `{}` is used by {} credentials", method, credentials),
		fragment: Fragment::None,
		label: Some("method in use".to_string()),
		help: Some(format!(
			"drop those credentials first with DROP AUTHENTICATION FOR <user> {{ method: {} }}",
			method
		)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn promote_guest_not_allowed(method: String) -> Diagnostic {
	Diagnostic {
		code: "CA_121".to_string(),
		rql: None,
		message: format!("authentication method `{}` cannot promote guests", method),
		fragment: Fragment::None,
		label: Some("promote_guest not allowed".to_string()),
		help: Some("remove promote_guest, or set it to false".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn unknown_method_setting(method: String, key: String) -> Diagnostic {
	Diagnostic {
		code: "CA_122".to_string(),
		rql: None,
		message: format!("authentication method `{}` has no setting `{}`", method, key),
		fragment: Fragment::None,
		label: Some("unknown setting".to_string()),
		help: Some("remove the setting; see the provider's accepted settings".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn unknown_authentication_provider(name: String, registered: Vec<String>) -> Diagnostic {
	Diagnostic {
		code: "CA_125".to_string(),
		rql: None,
		message: format!("unknown authentication provider `{}`", name),
		fragment: Fragment::None,
		label: Some("unknown provider".to_string()),
		help: Some(format!("registered providers: {}", registered.join(", "))),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn authentication_method_host_secret_missing(method: String, key: String) -> Diagnostic {
	Diagnostic {
			code: "CA_123".to_string(),
			rql: None,
			message: format!("authentication method `{}` needs a host secret `{}`", method, key),
			fragment: Fragment::None,
			label: Some("host secret missing".to_string()),
			help: Some(
				"configure it on the server with AuthConfigurator::github_client_secret; it is never stored in the catalog"
					.to_string(),
			),
			column: None,
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn missing_method_setting(method: String, key: String) -> Diagnostic {
	Diagnostic {
		code: "CA_126".to_string(),
		rql: None,
		message: format!("authentication method `{}` requires setting `{}`", method, key),
		fragment: Fragment::None,
		label: Some("missing setting".to_string()),
		help: Some(format!("add {}: '<value>' to the WITH block", key)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn identity_attribute_optional(name: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_144".to_string(),
		rql: None,
		message: format!("user attribute `{}` cannot be optional", name),
		fragment,
		label: Some("optional user attribute type".to_string()),
		help: Some(
			"attributes are inherently optional (unset reads as none); declare the type bare".to_string()
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
