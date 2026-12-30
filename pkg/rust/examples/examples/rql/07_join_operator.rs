// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use reifydb::{Params, embedded};
use reifydb_examples::log_query;
use tracing::info;

fn main() {
	// Create and start an in-memory database
	let db = embedded::memory().build().unwrap();

	// Set up sample data with relationships
	db.admin_as_root("create namespace company", Params::None).unwrap();

	// Create employees table
	db.admin_as_root(
		r#"
		create table company::employees {
			emp_id: int32,
			name: utf8,
			dept_id: int32,
			salary: int32
		}
		"#,
		Params::None,
	)
	.unwrap();

	// Create departments table
	db.admin_as_root(
		r#"
		create table company::departments {
			dept_id: int32,
			dept_name: utf8,
			location: utf8
		}
		"#,
		Params::None,
	)
	.unwrap();

	// Create projects table
	db.admin_as_root(
		r#"
		create table company::projects {
			project_id: int32,
			project_name: utf8,
			dept_id: int32,
			budget: int32
		}
		"#,
		Params::None,
	)
	.unwrap();

	// Insert data
	db.command_as_root(
		r#"
		INSERT company::employees [
			{ emp_id: 1, name: "Alice", dept_id: 10, salary: 75000 },
			{ emp_id: 2, name: "Bob", dept_id: 20, salary: 65000 },
			{ emp_id: 3, name: "Carol", dept_id: 10, salary: 80000 },
			{ emp_id: 4, name: "Dave", dept_id: 30, salary: 70000 },
			{ emp_id: 5, name: "Eve", dept_id: 20, salary: 72000 },
			{ emp_id: 6, name: "Frank", dept_id: 40, salary: 68000 }
		]
		"#,
		Params::None,
	)
	.unwrap();

	db.command_as_root(
		r#"
		INSERT company::departments [
			{ dept_id: 10, dept_name: "Engineering", location: "Building A" },
			{ dept_id: 20, dept_name: "Sales", location: "Building B" },
			{ dept_id: 30, dept_name: "Marketing", location: "Building C" }
		]
		"#,
		Params::None,
	)
	.unwrap();

	db.command_as_root(
		r#"
		INSERT company::projects [
			{ project_id: 1, project_name: "Project Alpha", dept_id: 10, budget: 100000 },
			{ project_id: 2, project_name: "Project Beta", dept_id: 20, budget: 50000 },
			{ project_id: 3, project_name: "Project Gamma", dept_id: 10, budget: 75000 },
			{ project_id: 4, project_name: "Project Delta", dept_id: 30, budget: 60000 }
		]
		"#,
		Params::None,
	)
	.unwrap();

	// Example 1: Inner join
	info!("Example 1: Inner join employees with departments");
	log_query(
		r#"from company::employees
inner join {
  from company::departments
} as departments using (dept_id, departments.dept_id)"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from company::employees
			inner join {
				from company::departments
			} as departments using (dept_id, departments.dept_id)
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 2: Left join (keeps every employee, even one with no department)
	info!("\nExample 2: Left join employees with departments");
	log_query(
		r#"from company::employees
left join {
  from company::departments
} as departments using (dept_id, departments.dept_id)"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from company::employees
			left join {
				from company::departments
			} as departments using (dept_id, departments.dept_id)
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 3: Natural join (joins on common column name)
	info!("\nExample 3: Natural join (automatic on dept_id)");
	log_query(
		r#"from company::employees
natural join { from company::departments } as departments"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from company::employees
			natural join { from company::departments } as departments
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 4: Join with filter
	info!("\nExample 4: Join then filter for specific location");
	log_query(
		r#"from company::employees
inner join {
  from company::departments
} as departments using (dept_id, departments.dept_id)
filter departments_location == "Building A""#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from company::employees
			inner join {
				from company::departments
			} as departments using (dept_id, departments.dept_id)
			filter departments_location == "Building A"
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 5: Join with projection
	info!("\nExample 5: Join and select specific columns");
	log_query(
		r#"from company::employees
inner join {
  from company::departments
} as departments using (dept_id, departments.dept_id)
map { name, dept_name, salary }"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from company::employees
			inner join {
				from company::departments
			} as departments using (dept_id, departments.dept_id)
			map { name, departments_dept_name, salary }
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 6: Multiple joins
	info!("\nExample 6: Join employees with departments and projects");
	log_query(
		r#"from company::employees
inner join {
  from company::departments
} as departments using (dept_id, departments.dept_id)
inner join {
  from company::projects
} as projects using (departments_dept_id, projects.dept_id)"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from company::employees
			inner join {
				from company::departments
			} as departments using (dept_id, departments.dept_id)
			inner join {
				from company::projects
			} as projects using (departments_dept_id, projects.dept_id)
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 7: Join with aggregation
	info!("\nExample 7: Join and aggregate - average salary by department");
	log_query(
		r#"from company::employees
inner join {
  from company::departments
} as departments using (dept_id, departments.dept_id)
aggregate { avg(salary), count(emp_id) }
  by {dept_name}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from company::employees
			inner join {
				from company::departments
			} as departments using (dept_id, departments.dept_id)
			aggregate { math::avg(salary), math::count(emp_id) }
				by {departments_dept_name}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}
}
