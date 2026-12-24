# arrow-stats

Zero-allocation columnar statistics collection (`Arrow::Stats::Collector`, `ColumnStats`, `TableStats`), sound min/max/null/partition pruning (`Arrow::Stats::Pruner`), Apache Parquet-compatible Split-Block Bloom Filters (`SplitBlockBloomFilter`, `Hasher`, `BloomFilterCache`), and thread-safe scan telemetry (`ReadMetrics`) for Crystal Arrow formats.

## Features

- **Column & Table Statistics (`Arrow::Stats::ColumnStats`, `Arrow::Stats::TableStats`, `Arrow::Stats::Collector`):** Computes `null_count`, `min`, `max`, and `nan_count` in zero-allocation raw pointer loops across primitives, booleans, `Utf8View`, `BinaryView`, `Decimal128`, `NullColumnArray`, and `ConstantArray` while respecting `RecordBatch#selection`, with associative `merge`.
- **Sound Statistics & Partition Pruning (`Arrow::Stats::Pruner`):** Evaluates `Arrow::Predicate` trees (`can_prune?`, `can_prune_all?`, `can_prune_bounds?`) against column min/max/null/NaN stats and partition values (handling `AND`, `OR`, `NOT`, `IN`/`NOT IN`, `IS [NOT] NULL`, and IEEE-754 NaN conservatism).
- **Split-Block Bloom Filters (`Arrow::Stats::SplitBlockBloomFilter`, `Arrow::Stats::Hasher`, `Arrow::Stats::BloomFilterCache`):** Putze/Sanders/Singler 256-bit cache-line-aligned Parquet SBBF with spec-exact XXH64 (seed = 0) zero-allocation hashing, 4-way unrolled batch inserts, vectorized `filter_column`/`filter_columns` returning an `Arrow::SelectionVector`, bitwise `merge!`, Parquet byte serialization (`to_bytes`/`from_bytes`), and thread-safe `BloomFilterCache`.
- **Thread-Safe Scan Telemetry (`Arrow::Stats::ReadMetrics`):** Atomic counters for `files_total`, `files_pruned`, `files_read`, `row_groups_read`, `row_groups_pruned`, `stripes_read`, `stripes_pruned`, `bloom_pruned`, `rows_read`, and `bytes_read`, with `merge` and `reset`.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-stats:
    github: arrow-cr/arrow-stats
    version: ~> 1.0.0
```

## Quick Example

```crystal
require "arrow-stats"

pool = Arrow::MemoryPool.new
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
])

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool),
  Arrow::Utf8ViewArray.from_values(["us-east", "eu-west", "us-east"], pool: pool),
] of Arrow::ColumnArray)

# Collect min/max/null stats and prune predicates soundly
stats = Arrow::Stats::Collector.collect(schema, [batch])
pred = Arrow::Predicate.gt("id", 100_i64)
puts Arrow::Stats::Pruner.can_prune?(pred, stats.row_count, stats.columns) # => true

# Build a Parquet-compatible Split-Block Bloom Filter and probe a column
sbbf = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(100_i64, fpp: 0.01)
sbbf.insert_column(batch["region"])
puts sbbf.might_contain?("us-east") # => true
puts sbbf.might_contain?("ap-south") # => false

batch.release
pool.trim_cache
```

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
```

## License

MIT
