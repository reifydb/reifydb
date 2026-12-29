# Statement Handling

## AI Instructions

**CRITICAL: NEVER SKIP ANY TEST CASES** - You MUST generate tests for EVERY SINGLE test case in this specification. Each test represents essential behavior that must be verified. Skipping tests breaks cross-language compatibility verification.

When implementing tests from this specification:
1. These tests verify how the client handles multiple statements, empty statements, and statement separators
2. Test both `command` and `query` operations as they should behave identically for statement parsing
3. Only statements marked `OUTPUT` produce a result set, in statement order; with no `OUTPUT` marker, only the last statement's result set comes back
4. Empty statements never produce result sets

## Test Specification
```yaml
suite: Statement Handling
description: Tests for multiple statement execution, empty statements, and statement separators
tags: [statements, parsing, multiple-results]
```

## Test Cases

### no_statements
```yaml
operation: command
statement: ""
params: null
expected:
  status: success
  results: 0
  output: |
    (empty)
```

### single_empty_statement
```yaml
operation: command
statement: ";"
params: null
expected:
  status: success
  results: 0
  output: |
    (empty)
```

### many_empty_statements
```yaml
operation: command
statement: ";;;;;"
params: null
expected:
  status: success
  results: 0
  output: |
    (empty)
```

### mixed_empty_and_non_empty
```yaml
operation: command
statement: ";OUTPUT MAP {one: 1} ;;;OUTPUT MAP {two: 2}"
params: null
expected:
  status: success
  results: 2
  output: |
    Result set 1:
    +-------+
    |  one  |
    +-------+
    |   1   |
    +-------+
    
    Result set 2:
    +-------+
    |  two  |
    +-------+
    |   2   |
    +-------+
```

### single_statement_with_semicolon
```yaml
operation: command
statement: "MAP {result: 1};"
params: null
expected:
  status: success
  results: 1
  output: |
    +----------+
    |  result  |
    +----------+
    |     1    |
    +----------+
```

### multiple_statements_same_structure
```yaml
operation: command
statement: "OUTPUT MAP {result: 1};OUTPUT MAP {result: 2};OUTPUT MAP {result: 3};"
params: null
expected:
  status: success
  results: 3
  output: |
    Result set 1:
    +----------+
    |  result  |
    +----------+
    |     1    |
    +----------+
    
    Result set 2:
    +----------+
    |  result  |
    +----------+
    |     2    |
    +----------+
    
    Result set 3:
    +----------+
    |  result  |
    +----------+
    |     3    |
    +----------+
```

### multiple_statements_different_structure
```yaml
operation: command
statement: "OUTPUT MAP {result: 1};OUTPUT MAP { a: 2, b: 3 };OUTPUT MAP {result: 'ReifyDB'};"
params: null
expected:
  status: success
  results: 3
  output: |
    Result set 1:
    +----------+
    |  result  |
    +----------+
    |     1    |
    +----------+
    
    Result set 2:
    +------+------+
    |  a   |  b   |
    +------+------+
    |  2   |  3   |
    +------+------+
    
    Result set 3:
    +----------+
    |  result  |
    +----------+
    | ReifyDB  |
    +----------+
```

### statement_without_trailing_semicolon
```yaml
operation: command
statement: "MAP {x: 1}"
params: null
expected:
  status: success
  results: 1
  output: |
    +------+
    |  x   |
    +------+
    |  1   |
    +------+
```

### multiple_statements_no_trailing_semicolon
```yaml
operation: command
statement: "OUTPUT MAP {x: 1};OUTPUT MAP {y: 2}"
params: null
expected:
  status: success
  results: 2
  output: |
    Result set 1:
    +------+
    |  x   |
    +------+
    |  1   |
    +------+
    
    Result set 2:
    +------+
    |  y   |
    +------+
    |  2   |
    +------+
```

### statement_with_whitespace
```yaml
operation: command
statement: "  OUTPUT MAP {result: 1}  ;  OUTPUT MAP {result: 2}  "
params: null
expected:
  status: success
  results: 2
  output: |
    Result set 1:
    +----------+
    |  result  |
    +----------+
    |     1    |
    +----------+
    
    Result set 2:
    +----------+
    |  result  |
    +----------+
    |     2    |
    +----------+
```

## Query Tests

All the above test cases should also be executed using `query` operation instead of `command` to ensure both operations handle statements identically.

### query_no_statements
```yaml
operation: query
statement: ""
params: null
expected:
  status: success
  results: 0
  output: |
    (empty)
```

### query_single_empty_statement
```yaml
operation: query
statement: ";"
params: null
expected:
  status: success
  results: 0
  output: |
    (empty)
```

### query_many_empty_statements
```yaml
operation: query
statement: ";;;;;"
params: null
expected:
  status: success
  results: 0
  output: |
    (empty)
```

### query_mixed_empty_and_non_empty
```yaml
operation: query
statement: ";OUTPUT MAP {one: 1} ;;;OUTPUT MAP {two: 2}"
params: null
expected:
  status: success
  results: 2
  output: |
    Result set 1:
    +-------+
    |  one  |
    +-------+
    |   1   |
    +-------+
    
    Result set 2:
    +-------+
    |  two  |
    +-------+
    |   2   |
    +-------+
```

### query_single_statement_with_semicolon
```yaml
operation: query
statement: "MAP {result: 1};"
params: null
expected:
  status: success
  results: 1
  output: |
    +----------+
    |  result  |
    +----------+
    |     1    |
    +----------+
```

### query_multiple_statements_same_structure
```yaml
operation: query
statement: "OUTPUT MAP {result: 1};OUTPUT MAP {result: 2};OUTPUT MAP {result: 3};"
params: null
expected:
  status: success
  results: 3
  output: |
    Result set 1:
    +----------+
    |  result  |
    +----------+
    |     1    |
    +----------+
    
    Result set 2:
    +----------+
    |  result  |
    +----------+
    |     2    |
    +----------+
    
    Result set 3:
    +----------+
    |  result  |
    +----------+
    |     3    |
    +----------+
```

### query_multiple_statements_different_structure
```yaml
operation: query
statement: "OUTPUT MAP {result: 1};OUTPUT MAP { a: 2, b: 3 };OUTPUT MAP {result: 'ReifyDB'};"
params: null
expected:
  status: success
  results: 3
  output: |
    Result set 1:
    +----------+
    |  result  |
    +----------+
    |     1    |
    +----------+
    
    Result set 2:
    +------+------+
    |  a   |  b   |
    +------+------+
    |  2   |  3   |
    +------+------+
    
    Result set 3:
    +----------+
    |  result  |
    +----------+
    | ReifyDB  |
    +----------+
```

## Implementation Notes

### TypeScript
- The results array holds one result set per `OUTPUT` statement, in order, or just the last statement's result set when none is marked
- Empty statements never produce result sets
- Use a `Shape` definition for each result set structure

### Rust
- For snapshot tests, consider how to represent multiple result sets
- May need special handling for empty results vs. multiple results
- Ensure result set ordering is preserved