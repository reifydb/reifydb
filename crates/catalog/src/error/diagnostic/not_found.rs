// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

use crate::error::kind::CatalogObjectKind;

pub(crate) fn not_found(kind: CatalogObjectKind, namespace: String, name: String, fragment: Fragment) -> Diagnostic {
	let (code, kind_str, help) = match kind {
			CatalogObjectKind::Namespace => (
				"CA_002",
				"namespace",
				"make sure the namespace exists before using it or create it first".to_string(),
			),
			CatalogObjectKind::Table => (
				"CA_004",
				"table",
				"ensure the table exists or create it first using `CREATE TABLE`".to_string(),
			),
			CatalogObjectKind::View => (
				"CA_004",
				"view",
				"ensure the view exists or create it first using `CREATE VIEW`".to_string(),
			),
			CatalogObjectKind::Flow => (
				"CA_031",
				"flow",
				"ensure the flow exists or create it first using `CREATE FLOW`".to_string(),
			),
			CatalogObjectKind::RingBuffer => (
				"CA_006",
				"ring buffer",
				"ensure the ring buffer exists or create it first using `CREATE RING BUFFER`".to_string(),
			),
			CatalogObjectKind::Queue => (
				"CA_096",
				"queue",
				"ensure the queue exists or create it first using `CREATE QUEUE`".to_string(),
			),
			CatalogObjectKind::Dictionary => (
				"CA_007",
				"dictionary",
				"ensure the dictionary exists or create it first using `CREATE DICTIONARY`".to_string(),
			),
			CatalogObjectKind::Enum => (
				"CA_002",
				"enum",
				format!("create the enum first with `CREATE ENUM {}::{} {{ ... }}`", namespace, name),
			),
			CatalogObjectKind::Event => (
				"CA_002",
				"event",
				format!("create the event first with `CREATE EVENT {}::{} {{ ... }}`", namespace, name),
			),
			CatalogObjectKind::VirtualTable => (
				"CA_023",
				"virtual table",
				"ensure the virtual table is registered before using it".to_string(),
			),
			CatalogObjectKind::Handler => (
				"CA_004",
				"handler",
				"ensure the handler exists or create it first using `CREATE HANDLER`".to_string(),
			),
			CatalogObjectKind::Series => (
				"CA_024",
				"series",
				"ensure the series exists or create it first using `CREATE SERIES`".to_string(),
			),
			CatalogObjectKind::Identity => (
				"CA_043",
				"identity",
				"ensure the identity exists or create it first using `CREATE IDENTITY`".to_string(),
			),
			CatalogObjectKind::IdentityAttribute => (
				"CA_091",
				"user attribute",
				format!("declare the attribute first with `CREATE USER ATTRIBUTE {}: <type>`", name),
			),
			CatalogObjectKind::Role => (
				"CA_044",
				"role",
				"ensure the role exists or create it first using `CREATE ROLE`".to_string(),
			),
			CatalogObjectKind::Policy => (
				"CA_045",
				"policy",
				"ensure the policy exists or create it first".to_string(),
			),
			CatalogObjectKind::Migration => (
				"CA_047",
				"migration",
				"ensure the migration exists or create it first using `CREATE MIGRATION`".to_string(),
			),
			CatalogObjectKind::Column => (
				"CA_004",
				"column",
				"ensure the column exists in the definition".to_string(),
			),
			CatalogObjectKind::Source => (
				"CA_062",
				"source",
				"ensure the source exists or create it first using `CREATE SOURCE`".to_string(),
			),
			CatalogObjectKind::Sink => (
				"CA_063",
				"sink",
				"ensure the sink exists or create it first using `CREATE SINK`".to_string(),
			),
			CatalogObjectKind::Procedure => (
				"CA_082",
				"procedure",
				"ensure the procedure exists or create it first using `CREATE PROCEDURE`".to_string(),
			),
			CatalogObjectKind::TestProcedure => (
				"CA_083",
				"test procedure",
				"ensure the test procedure exists or create it first using `CREATE TEST PROCEDURE`".to_string(),
			),
			CatalogObjectKind::Binding => (
				"CA_088",
				"binding",
				"ensure the binding exists or create it first using `CREATE <PROTOCOL> BINDING`".to_string(),
			),
			CatalogObjectKind::Relationship => (
				"CA_024",
				"relationship",
				"ensure the relationship exists or create it first using `CREATE RELATIONSHIP`".to_string(),
			),
			CatalogObjectKind::AuthenticationMethod => (
				"CA_118",
				"authentication method",
				format!("declare it first with `CREATE AUTHENTICATION METHOD {} WITH {{ ttl: ... }}`", name),
			),
			CatalogObjectKind::WindowedViewGroup => (
				"CA_135",
				"windowed view group",
				"ensure the windowed view group exists or create it first using `CREATE DEFERRED WINDOWED VIEW GROUP`".to_string(),
			),
			CatalogObjectKind::DurableSubscription => (
				"CA_142",
				"durable subscription",
				"ensure the durable subscription exists or create it first using `CREATE DURABLE SUBSCRIPTION`".to_string(),
			),
			CatalogObjectKind::Token => (
				"CA_139",
				"token",
				"the token was revoked or has expired; log in again".to_string(),
			),
			CatalogObjectKind::Credential => (
				"CA_145",
				"credential",
				"ensure the user has a credential for this method or create it first using `CREATE AUTHENTICATION`".to_string(),
			),
			CatalogObjectKind::Grant => (
				"CA_147",
				"grant",
				"list the roles of the user in `system::granted_roles`, or grant the role first using `GRANT`".to_string(),
			),
		};
	let message = match kind {
		CatalogObjectKind::Namespace => {
			format!("{} `{}` not found", kind_str, namespace)
		}
		CatalogObjectKind::Grant => {
			format!("{} `{}` to `{}` not found", kind_str, name, namespace)
		}
		CatalogObjectKind::Migration
		| CatalogObjectKind::IdentityAttribute
		| CatalogObjectKind::AuthenticationMethod
		| CatalogObjectKind::Credential => format!("{} `{}` not found", kind_str, name),
		_ => format!("{} `{}::{}` not found", kind_str, namespace, name),
	};
	let label_str = match kind {
		CatalogObjectKind::Namespace => "unknown namespace reference".to_string(),
		CatalogObjectKind::Enum => "unknown enum".to_string(),
		CatalogObjectKind::Event => "unknown event reference".to_string(),
		_ => format!("unknown {} reference", kind_str),
	};
	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		fragment,
		label: Some(label_str),
		help: Some(help),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
