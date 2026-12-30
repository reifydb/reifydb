// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::relationship::RelationshipToCreate;
use reifydb_codec::result_set::ResultSet;
use reifydb_model::interface::catalog::{
	id::{
		column::ColumnId,
		object::{NamespaceId, TableId},
	},
	relationship::{RelationshipCardinality, RelationshipJunction},
};
use reifydb_testing::{engine::TestEngine, flow::rows::normalized_columns};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{Value, identity::IdentityId},
};

struct Fixture {
	namespace: NamespaceId,
	source_table: TableId,
	source_column: ColumnId,
	target_table: TableId,
	target_column: ColumnId,
	junction_table: TableId,
	junction_source: ColumnId,
	junction_target: ColumnId,
}

impl Fixture {
	fn new(t: &TestEngine, ns: &str) -> Self {
		t.admin(&format!("CREATE NAMESPACE {ns}"));
		t.admin(&format!("CREATE TABLE {ns}::parent {{ id: int32 }}"));
		t.admin(&format!("CREATE TABLE {ns}::child {{ parent_id: int32 }}"));
		t.admin(&format!("CREATE TABLE {ns}::link {{ src_id: int32, tgt_id: int32 }}"));

		let catalog = t.catalog();
		let mut probe = t.begin_admin(IdentityId::system()).unwrap();
		let namespace =
			catalog.find_namespace_by_name(&mut Transaction::Admin(&mut probe), ns).unwrap().unwrap().id();
		let source_table = catalog
			.find_table_by_name(&mut Transaction::Admin(&mut probe), namespace, "parent")
			.unwrap()
			.unwrap()
			.id;
		let target_table = catalog
			.find_table_by_name(&mut Transaction::Admin(&mut probe), namespace, "child")
			.unwrap()
			.unwrap()
			.id;
		let junction_table = catalog
			.find_table_by_name(&mut Transaction::Admin(&mut probe), namespace, "link")
			.unwrap()
			.unwrap()
			.id;
		let source_columns = catalog.list_columns(&mut Transaction::Admin(&mut probe), source_table).unwrap();
		let source_column = source_columns.iter().find(|c| c.name == "id").unwrap().id;
		let target_columns = catalog.list_columns(&mut Transaction::Admin(&mut probe), target_table).unwrap();
		let target_column = target_columns.iter().find(|c| c.name == "parent_id").unwrap().id;
		let junction_columns =
			catalog.list_columns(&mut Transaction::Admin(&mut probe), junction_table).unwrap();
		let junction_source = junction_columns.iter().find(|c| c.name == "src_id").unwrap().id;
		let junction_target = junction_columns.iter().find(|c| c.name == "tgt_id").unwrap().id;

		Self {
			namespace,
			source_table,
			source_column,
			target_table,
			target_column,
			junction_table,
			junction_source,
			junction_target,
		}
	}
}

#[test]
fn vtable_returns_one_row_per_relationship_with_correct_columns() {
	let t = TestEngine::new();
	let f = Fixture::new(&t, "rel_vtable_a");
	let catalog = t.catalog();

	{
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		catalog.create_relationship(&mut txn, mk_simple(&f, "r_one_one", RelationshipCardinality::OneToOne))
			.unwrap();
		catalog.create_relationship(&mut txn, mk_simple(&f, "r_many_one", RelationshipCardinality::ManyToOne))
			.unwrap();
		catalog.create_relationship(&mut txn, mk_simple(&f, "r_one_many", RelationshipCardinality::OneToMany))
			.unwrap();
		catalog.create_relationship(
			&mut txn,
			RelationshipToCreate {
				name: Fragment::internal("r_many_many"),
				namespace: f.namespace,
				source: f.source_table.into(),
				source_column: f.source_column,
				target: f.target_table.into(),
				target_column: f.target_column,
				junction: Some(RelationshipJunction {
					object: f.junction_table.into(),
					source_column: f.junction_source,
					target_column: f.junction_target,
				}),
				cardinality: RelationshipCardinality::ManyToMany,
			},
		)
		.unwrap();
		txn.commit().unwrap();
	}

	let result_sets = t.query("from system::relationships sort {id:ASC}");
	let result_set = result_sets.first().expect("expected at least one result set");

	let expected = [
		"id",
		"namespace_id",
		"name",
		"source_id",
		"source_column_id",
		"target_id",
		"target_column_id",
		"junction_id",
		"junction_source_column_id",
		"junction_target_column_id",
		"cardinality",
	];
	for col_name in expected {
		assert!(
			result_set.layout.columns().iter().any(|column| column.name == col_name),
			"missing column {col_name}"
		);
	}

	let cardinality = column(result_set, "cardinality");
	assert_eq!(cardinality.len(), 4, "expected 4 relationship rows");

	let card_values: Vec<String> = (0..cardinality.len()).map(|i| cardinality[i].to_string()).collect();
	assert_eq!(card_values, vec!["1:1", "N:1", "1:N", "N:M"]);

	let names: Vec<String> = (0..4).map(|i| column(result_set, "name")[i].to_string()).collect();
	assert_eq!(names, vec!["r_one_one", "r_many_one", "r_one_many", "r_many_many"]);

	let junction_id = column(result_set, "junction_id");
	assert_eq!(junction_id[0].to_string(), "0");
	assert_eq!(junction_id[1].to_string(), "0");
	assert_eq!(junction_id[2].to_string(), "0");
	assert_eq!(junction_id[3].to_string(), f.junction_table.number().to_string());

	let junction_source_column_id = column(result_set, "junction_source_column_id");
	assert_eq!(junction_source_column_id[0].to_string(), "0");
	assert_eq!(junction_source_column_id[3].to_string(), f.junction_source.0.to_string());

	let junction_target_column_id = column(result_set, "junction_target_column_id");
	assert_eq!(junction_target_column_id[0].to_string(), "0");
	assert_eq!(junction_target_column_id[3].to_string(), f.junction_target.0.to_string());

	let source_id = column(result_set, "source_id");
	for i in 0..4 {
		assert_eq!(source_id[i].to_string(), f.source_table.number().to_string());
	}

	let namespace_id = column(result_set, "namespace_id");
	for i in 0..4 {
		assert_eq!(namespace_id[i].to_string(), f.namespace.0.to_string());
	}
}

#[test]
fn vtable_filter_by_source_id_returns_only_matching_rows() {
	let t = TestEngine::new();
	let f = Fixture::new(&t, "rel_vtable_b");
	let catalog = t.catalog();

	{
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		catalog.create_relationship(&mut txn, mk_simple(&f, "from_parent", RelationshipCardinality::OneToMany))
			.unwrap();
		catalog.create_relationship(
			&mut txn,
			RelationshipToCreate {
				name: Fragment::internal("from_child"),
				namespace: f.namespace,
				source: f.target_table.into(),
				source_column: f.target_column,
				target: f.source_table.into(),
				target_column: f.source_column,
				junction: None,
				cardinality: RelationshipCardinality::ManyToOne,
			},
		)
		.unwrap();
		txn.commit().unwrap();
	}

	let rql = format!(
		"from system::relationships filter {{source_id == {}}} sort {{name:ASC}}",
		f.source_table.number()
	);
	let result_sets = t.query(&rql);
	let result_set = result_sets.first().expect("expected at least one result set");

	let names: Vec<String> =
		(0..column(result_set, "name").len()).map(|i| column(result_set, "name")[i].to_string()).collect();
	assert_eq!(names, vec!["from_parent"]);
}

#[test]
fn ddl_create_one_to_one_relationship_persists_and_appears_in_vtable() {
	let t = TestEngine::new();
	let _f = Fixture::new(&t, "ddl_rel_a");

	t.admin("CREATE RELATIONSHIP r_one_one
		    ON ddl_rel_a::parent(id)
		    REFERENCES ddl_rel_a::child(parent_id)
		    WITH { cardinality: '1:1' }");

	let result_sets = t.query("from system::relationships filter {name == 'r_one_one'}");
	let result_set = result_sets.first().unwrap();
	assert_eq!(column(result_set, "name").len(), 1);
	assert_eq!(column(result_set, "cardinality")[0].to_string(), "1:1");
	assert_eq!(column(result_set, "junction_id")[0].to_string(), "0");
}

#[test]
fn ddl_create_many_to_many_with_through_records_junction() {
	let t = TestEngine::new();
	let f = Fixture::new(&t, "ddl_rel_b");

	t.admin("CREATE RELATIONSHIP r_n_m
		    ON ddl_rel_b::parent(id)
		    THROUGH ddl_rel_b::link(src_id, tgt_id)
		    REFERENCES ddl_rel_b::child(parent_id)
		    WITH { cardinality: 'N:M' }");

	let result_sets = t.query("from system::relationships filter {name == 'r_n_m'}");
	let result_set = result_sets.first().unwrap();
	assert_eq!(column(result_set, "cardinality")[0].to_string(), "N:M");
	assert_eq!(column(result_set, "junction_id")[0].to_string(), f.junction_table.number().to_string());
	assert_eq!(column(result_set, "junction_source_column_id")[0].to_string(), f.junction_source.0.to_string());
	assert_eq!(column(result_set, "junction_target_column_id")[0].to_string(), f.junction_target.0.to_string());
}

#[test]
fn ddl_create_n_m_without_through_is_rejected_at_parse() {
	let t = TestEngine::new();
	let _f = Fixture::new(&t, "ddl_rel_c");

	let err = t.admin_err(
		"CREATE RELATIONSHIP bad
		    ON ddl_rel_c::parent(id)
		    REFERENCES ddl_rel_c::child(parent_id)
		    WITH { cardinality: 'N:M' }",
	);
	assert!(err.contains("THROUGH") || err.to_lowercase().contains("junction"), "unexpected error: {err}");
}

#[test]
fn ddl_create_one_to_one_with_through_is_rejected_at_parse() {
	let t = TestEngine::new();
	let _f = Fixture::new(&t, "ddl_rel_d");

	let err = t.admin_err(
		"CREATE RELATIONSHIP bad
		    ON ddl_rel_d::parent(id)
		    THROUGH ddl_rel_d::link(src_id, tgt_id)
		    REFERENCES ddl_rel_d::child(parent_id)
		    WITH { cardinality: '1:1' }",
	);
	assert!(err.contains("THROUGH") || err.to_lowercase().contains("junction"), "unexpected error: {err}");
}

#[test]
fn ddl_drop_relationship_removes_it_from_vtable() {
	let t = TestEngine::new();
	let _f = Fixture::new(&t, "ddl_rel_e");

	t.admin("CREATE RELATIONSHIP gone_soon
		    ON ddl_rel_e::parent(id)
		    REFERENCES ddl_rel_e::child(parent_id)
		    WITH { cardinality: '1:N' }");
	let before = t.query("from system::relationships filter {name == 'gone_soon'}");
	assert_eq!(column(before.first().unwrap(), "name").len(), 1);

	t.admin("DROP RELATIONSHIP gone_soon ON ddl_rel_e::parent");

	let after = t.query("from system::relationships filter {name == 'gone_soon'}");
	assert_eq!(column(after.first().unwrap(), "name").len(), 0);
}

#[test]
fn ddl_drop_if_exists_succeeds_when_missing() {
	let t = TestEngine::new();
	let _f = Fixture::new(&t, "ddl_rel_f");

	t.admin("DROP RELATIONSHIP IF EXISTS never_existed ON ddl_rel_f::parent");
}

#[test]
fn ddl_drop_without_if_exists_errors_when_missing() {
	let t = TestEngine::new();
	let _f = Fixture::new(&t, "ddl_rel_g");

	let err = t.admin_err("DROP RELATIONSHIP nope ON ddl_rel_g::parent");
	assert!(err.to_lowercase().contains("relationship") || err.contains("not found"), "unexpected error: {err}");
}

#[test]
fn ddl_duplicate_relationship_is_rejected() {
	let t = TestEngine::new();
	let _f = Fixture::new(&t, "ddl_rel_h");

	t.admin("CREATE RELATIONSHIP dup
		    ON ddl_rel_h::parent(id)
		    REFERENCES ddl_rel_h::child(parent_id)
		    WITH { cardinality: '1:1' }");

	let err = t.admin_err(
		"CREATE RELATIONSHIP dup
		    ON ddl_rel_h::parent(id)
		    REFERENCES ddl_rel_h::child(parent_id)
		    WITH { cardinality: '1:1' }",
	);
	assert!(
		err.to_lowercase().contains("already") || err.to_lowercase().contains("exists"),
		"unexpected error: {err}"
	);
}

fn column(result_set: &ResultSet, name: &str) -> Vec<Value> {
	result_set_try_column(result_set, name).unwrap_or_else(|e| panic!("missing column {name}: {e:?}"))
}

fn mk_simple(f: &Fixture, name: &str, cardinality: RelationshipCardinality) -> RelationshipToCreate {
	RelationshipToCreate {
		name: Fragment::internal(name),
		namespace: f.namespace,
		source: f.source_table.into(),
		source_column: f.source_column,
		target: f.target_table.into(),
		target_column: f.target_column,
		junction: None,
		cardinality,
	}
}

fn result_set_try_column(result_set: &ResultSet, name: &str) -> Result<Vec<Value>, String> {
	normalized_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _)| column == name)
		.map(|(_, values)| values)
		.ok_or_else(|| format!("column not found: {name}"))
}
