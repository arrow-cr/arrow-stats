# arrow-stats

Zero-allocation columnar statistics collection (`Arrow::Stats::Collector`, `ColumnStats`, `TableStats`), sound min/max/null/partition pruning (`Arrow::Stats::Pruner`), also by fields of structs, Apache Parquet-compatible Split-Block Bloom Filters (`SplitBlockBloomFilter`, `Hasher`, `BloomFilterCache`), HyperLogLog distinct counts (`DistinctSketch`), and thread-safe scan telemetry (`ReadMetrics`) for Crystal Arrow formats.

## Features

- **Column & Table Statistics (`Arrow::Stats::ColumnStats`, `Arrow::Stats::TableStats`, `Arrow::Stats::Collector`):** Computes `null_count`, `min`, `max`, and `nan_count` for every column type with an order, without allocating per row and respecting `RecordBatch#selection`. Bounds of decimals of any width are unscaled `Int128`s, those of dates and times are in the unit of the column, and those of `Float16` are `Float32`s. A `Decimal256` bound beyond an `Int128` is widened to its limit or, on the outside, unknown. Dictionary and run-end encoded columns have the bounds of the values their rows refer to. List, struct, map, union and interval columns get only a `null_count`. Batches whose unit or scale differs from the schema's leave the bounds unknown. `TableStats#merge` drops a bound, or a whole column, that either side does not know.
- **Unknown Statistics (`ColumnStats.new(null_count: nil, nan_count: nil)`, `ColumnStats.reported`):** A count may be unknown (`null_count_known?`, `nan_count_known?`), in which case it is only the least there may be. `ColumnStats.reported(data_type, min:, max:, null_count:, nan_count:)` builds the statistics from what a file states, for formats that do not report NaNs: the pruner then keeps chunks for `!=`, `NOT IN` and negated comparisons that a NaN could satisfy.
- **Distinct Counts (`Arrow::Stats::DistinctSketch`):** A mergeable, serializable HyperLogLog sketch for any column type, with a standard error of 1.6 % in 4 KiB by default. `Collector.collect(schema, batches, distinct_counts: true)` fills in `ColumnStats#distinct_count` with it.
- **Sound Statistics & Partition Pruning (`Arrow::Stats::Pruner`):** Evaluates `Arrow::Predicate` trees (`can_prune?`, `can_prune_all?`, `can_prune_bounds?`) against column min/max/null/NaN stats and partition values (handling `AND`, `OR`, `NOT`, `IN`/`NOT IN`, `IS [NOT] NULL`, and IEEE-754 NaN conservatism; an unknown bound or count never prunes, and one known bound is used alone). Pass `schema` to compare dates, times and decimals by value with literals of every kind, as `Predicate#normalize_for_schema` converts them; floats are compared with decimals after allowing for rounding. Without it, decimal bounds only compare with unscaled `Int128` literals.
- **Split-Block Bloom Filters (`Arrow::Stats::SplitBlockBloomFilter`, `Arrow::Stats::Hasher`, `Arrow::Stats::BloomFilterCache`):** Putze/Sanders/Singler 256-bit cache-line-aligned Parquet SBBF with spec-exact XXH64 (seed = 0) zero-allocation hashing, 4-way unrolled batch inserts, vectorized `filter_column`/`filter_columns` returning an `Arrow::SelectionVector`, a typed `might_contain?(literal, data_type)` for any predicate literal, bitwise `merge!`, Parquet byte serialization (`to_bytes`/`from_bytes`), and a thread-safe `BloomFilterCache`, which drops the filters used least recently beyond `max_bytes` (256 MiB). `Decimal128` and `Decimal256` are not hashed, because Parquet's hash depends on the width the writer chose; filters never rule them out.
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

# Estimate distinct counts, also across files
sketch = Arrow::Stats::DistinctSketch.new
sketch.insert_column(batch["region"])
other = Arrow::Stats::DistinctSketch.from_bytes(sketch.to_bytes)
puts sketch.merge(other).distinct_count # => 2

batch.release
pool.trim_cache
```

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## License

MIT
