# ReifyDB Examples

A collection of executable examples demonstrating ReifyDB's capabilities.

## Quick Start

```bash
# Run the simplest example using make
make basic-hello-world

# Or use cargo directly
cargo run --bin basic-hello-world
```

## Available Examples

### Basic Operations

| Make Command | Description                                        | Required Features |
|--------------|----------------------------------------------------|-------------------|
| `make basic-hello-world` | Simple hello world example with in-memory database | None |
| `make basic-tables` | Table creation and namespace definition example    | None |
| `make basic-enums` | Enum types: creation, insertion, querying, variant filtering | None |
| `make basic-events-and-handlers` | Events and handlers: CREATE EVENT, CREATE HANDLER, DISPATCH with field access | None |

### RQL (Query Language) Examples

| Make Command | Description | Required Features |
|--------------|-------------|-------------------|
| `make rql-from` | FROM operator: loading data from inline arrays and tables | None |
| `make rql-map` | MAP operator: projection and computed fields | None |
| `make rql-filter` | FILTER operator: filtering data with conditions | None |
| `make rql-sort` | SORT operator: sorting results | None |
| `make rql-take` | TAKE operator: limiting results | None |
| `make rql-aggregate` | AGGREGATE operator: aggregation functions (avg, sum, count) | None |
| `make rql-join` | JOIN operator: inner, left, and natural joins | None |
| `make rql-arithmetic` | Arithmetic expressions in queries | None |
| `make rql-comparison` | Comparison operators (==, !=, <, >, <=, >=, between) | None |
| `make rql-logical` | Logical operators (and, or, not, xor) | None |

### Export / Import Examples

| Make Command | Description | Required Features |
|--------------|-------------|-------------------|
| `make export-roundtrip` | Full logical backup/clone: export everything, re-import into a fresh database | None |
| `make export-schema-data-split` | Two-phase migrate: `schema_only` then `data_only` applied in order | None |
| `make export-selective` | Narrow exports by namespace / shape / kind, with dependency closure | None |
| `make export-tuning` | `batch_size` chunking and `if_not_exists` idempotent re-apply | None |

### Queue Examples

Each example demonstrates exactly one use case.

| Make Command | Description | Required Features |
|--------------|-------------|-------------------|
| `make queue-enqueue-claim` | Declare a queue, enqueue with `INSERT`, `queue::claim` a job and `queue::ack` it | None |
| `make queue-extend-lease` | A job outruns its lease and calls `queue::extend` before the deadline passes | None |
| `make queue-retry` | `retry: { attempts, backoff }`: `ack "err"` puts a job back, an exhausted budget buries it | None |
| `make queue-dead-replay` | `ack "dead"` buries a job, `queue::replay` puts it back once the cause is fixed | None |
| `make queue-ordered` | `ordered_by`: one job in flight per key, siblings park, `blocked_keys` counts them | None |
| `make queue-partitions` | `partition`: one FIFO per value, two workers claim side by side and never receive the same item | None |
| `make queue-deduplication` | `deduplicate` and `deduplication_key`: a retrying producer enqueues the work once | None |
| `make queue-delayed` | `not_before`: a job stays invisible to `queue::claim` until it comes due | None |
| `make queue-introspection` | `system::queues` and `system::queue::partitions`: the operator's view of a queue | None |
| `make queue-long-poll` | `claim_wait`: a worker parks until a producer inserts, instead of polling | None |

### Durable Subscription Examples

| Make Command | Description | Required Features |
|--------------|-------------|-------------------|
| `make durable-subscription-consume-in-process` | `durable_consume_as_root`: consume with a callback, release for a retry, and continue after a restart | sub_flow |

### Interceptor Examples

| Make Command | Description | Required Features |
|--------------|-------------|-------------------|
| `make intercept-table-view` | Table and view interceptors (pre/post hooks) | sub_flow |

## Project Structure

```
bin/examples/
├── Cargo.toml           # Package configuration
├── Makefile            # Convenience targets
├── README.md           # This file
├── src/
│   └── lib.rs          # Shared utilities
└── examples/
    ├── basic/          # Basic operations
    │   ├── 01_hello_world.rs
    │   ├── 02_basic_tables.rs
    │   ├── 03_enums.rs
    │   └── 04_events_and_handlers.rs
    └── rql/            # RQL query language examples
        ├── 01_from_operator.rs         # FROM operator
        ├── 02_map_operator.rs          # MAP operator
        ├── 03_filter_operator.rs       # FILTER operator
        ├── 04_sort_operator.rs         # SORT operator
        ├── 05_take_operator.rs         # TAKE operator
        ├── 06_aggregate_operator.rs    # AGGREGATE operator
        ├── 07_join_operator.rs         # JOIN operator
        ├── 08_arithmetic_expressions.rs # Arithmetic operations
        ├── 09_comparison_operators.rs  # Comparison operators
        └── 10_logical_operators.rs     # Logical operators
    └── queue/          # Queue examples, one use case each
        ├── 01_enqueue_and_claim.rs      # Declare, enqueue, claim, ack
        ├── 02_extend_lease.rs           # queue::extend
        ├── 03_retry_on_failure.rs       # retry attempts + backoff
        ├── 04_dead_and_replay.rs        # ack "dead" + queue::replay
        ├── 05_ordered_by_key.rs         # ordered_by, per-key exclusivity
        ├── 06_partitions.rs             # partition by, parallel workers
        ├── 07_deduplication.rs          # deduplicate / deduplication_key
        ├── 08_delayed_jobs.rs           # not_before
        ├── 09_introspection.rs          # system::queues, system::queue::partitions
        └── 10_long_poll.rs              # claim_wait
    └── durable_subscription/ # Durable subscription examples
        └── 01_consume_in_process.rs    # Callback, retry, restart
    └── intercept/      # Interceptor examples
        └── 01_table_view_interceptors.rs # Table and view hooks
    └── export/         # Export / import examples
        ├── 01_full_roundtrip.rs        # Full backup/clone round-trip
        ├── 02_schema_data_split.rs     # schema_only + data_only
        ├── 03_selective.rs             # namespace / shape / kind selection
        └── 04_tuning.rs                # batch_size + if_not_exists
```

## Running Examples

### Using Make (Recommended)
```bash
make basic-tables
```

### Using Cargo Directly
```bash
cargo run --bin basic-tables
```

## Development

### Building Examples
```bash
make build
```

### Clean Build
```bash
make clean
```

## Adding New Examples

As you add more examples:

1. Create the example file in the appropriate category directory
2. Register it in `Cargo.toml` with any required features:
   ```toml
   [[bin]]
   name = "example-name"
   path = "examples/category/filename.rs"
   required-features = ["feature-name"]  # if features are needed
   ```
3. Add a make target in the `Makefile`:
   ```makefile
   .PHONY: example-name
   example-name:
       cargo run --features feature-name --bin example-name
   ```
4. Update this README to document the new example


## License

See the main project LICENSE file.