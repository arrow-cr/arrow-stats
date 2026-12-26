require "./spec_helper"

private alias CS = Arrow::Stats::ColumnStats
private alias P = Arrow::Predicate
private alias T = Arrow::DataType
private alias Unit = Arrow::TimeUnit
private alias Collector = Arrow::Stats::Collector
private alias Pruner = Arrow::Stats::Pruner

# A column type together with what one of its stored integers means: `step` of the smallest
# steps that a literal may have, thousandths for decimals and nanoseconds for times.
private record Scaled, type : T, step : Int128 do
  def decimal? : Bool
    type.decimal?
  end

  def build(values : Array(Int32?), pool : Arrow::MemoryPool) : Arrow::ColumnArray
    case type.kind
    when .decimal256?
      Arrow::Int256Array.from_nullable(values.map { |v| v && Arrow::Int256.new(v) }, pool, type)
    when .decimal128?
      Arrow::Decimal128Array.from_nullable(values.map(&.try(&.to_i128)), type.decimal_precision, type.decimal_scale, pool: pool)
    when .date32?, .time32?, .decimal32?
      Arrow::Int32Array.from_nullable(values, pool, type)
    else
      Arrow::Int64Array.from_nullable(values.map(&.try(&.to_i64)), pool, type)
    end
  end

  # `steps` as text and, if there is one, as a number that a predicate takes.
  def literals(steps : Int128) : Array(Arrow::PredicateValue)
    literals = [] of Arrow::PredicateValue
    if decimal?
      sign = steps < 0 ? "-" : ""
      literals << "#{sign}#{steps.abs // 1000}.#{(steps.abs % 1000).to_s.rjust(3, '0')}"
      literals << (steps // 1000).to_i64 << (steps // 1000).to_i8 if steps % 1000 == 0
      literals << steps // step if steps % step == 0
    else
      time = Time.unix_ns(steps)
      literals << time.to_s(type.time? ? "%H:%M:%S.%N" : "%F %H:%M:%S.%N")
      literals << (steps // step).to_i64 << (steps // step).to_i32 if steps % step == 0
    end
    literals
  end
end

private SECOND = 1_000_000_000_i128
private DAY    = SECOND * 86_400

private TYPES = [
  Scaled.new(T.decimal32(9, 2), 10_i128),
  Scaled.new(T.decimal64(18, 1), 100_i128),
  Scaled.new(T.decimal128(38, 3), 1_i128),
  Scaled.new(T.decimal256(76, 2), 10_i128),
  Scaled.new(T.decimal32(5, -1), 10_000_i128),
  Scaled.new(T.date32, DAY),
  Scaled.new(T.date64, 1_000_000_i128),
  Scaled.new(T.time32(Unit::Second), SECOND),
  Scaled.new(T.time32(Unit::Millisecond), 1_000_000_i128),
  Scaled.new(T.time64(Unit::Microsecond), 1_000_i128),
  Scaled.new(T.time64(Unit::Nanosecond), 1_i128),
  Scaled.new(T.timestamp(Unit::Second), SECOND),
  Scaled.new(T.timestamp(Unit::Millisecond), 1_000_000_i128),
]

private OPS = Arrow::PredicateOp.values

private def holds?(op : Arrow::PredicateOp, order : Int32) : Bool
  case op
  in .eq?  then order == 0
  in .neq? then order != 0
  in .lt?  then order < 0
  in .lte? then order <= 0
  in .gt?  then order > 0
  in .gte? then order >= 0
  end
end

# Wraps `column` as it is, in a dictionary, or in runs of two rows each. Takes ownership.
private def encode(column : Arrow::ColumnArray, how : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
  case how
  when 0 then column
  when 1
    keys = Arrow::Int32Array.from_values((0...column.length).to_a, pool: pool)
    Arrow::DictionaryArray.new(keys, column)
  else
    builder = Arrow::RunEndEncodedArrayBuilder.new(pool: pool)
    column.length.times { builder.append_run(2) }
    builder.finish(column)
  end
end

private def int32s(values : Array, pool : Arrow::MemoryPool) : Arrow::Int32Array
  Arrow::Int32Array.from_nullable(values, pool: pool)
end

private def distinct_count(column : Arrow::ColumnArray) : Int64
  sketch = Arrow::Stats::DistinctSketch.new
  sketch.insert_column(column)
  column.release
  sketch.distinct_count
end

describe "Statistics of typed values" do
  it "prunes by value, exactly where no row matches, for literals of every kind" do
    with_checked_pool do |pool|
      random = Random.new(5)
      TYPES.each do |scaled|
        60.times do |round|
          # Times of day are not negative.
          range = scaled.type.time? ? 0..5 : -5..5
          values = Array.new(random.rand(1..6)) { random.rand(5) == 0 ? nil : random.rand(range) }
          column = encode(scaled.build(values, pool), round % 3, pool)
          rows = round % 3 == 2 ? values.flat_map { |value| [value, value] } : values
          selection = nil
          if round.odd?
            picked = rows.each_index.select { random.next_bool }.to_a
            picked << 0 if picked.empty?
            selection = Arrow::SelectionVector.from_indices(picked.map(&.to_u32), pool: pool)
            rows = picked.map { |row| rows[row] }
          end
          stats = Collector.collect_column(column, selection)
          stats.null_count.should eq(rows.count(nil))
          exact = rows.compact.map { |value| scaled.step * value }
          schema = Arrow::Schema.new([Arrow::Field.new("x", column.data_type)])
          filter = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(100_i64)
          filter.insert_column(column, selection)

          steps = scaled.step * random.rand(range)
          steps += random.rand(scaled.step) if random.next_bool
          prunes = ->(predicate : P) { Pruner.can_prune?(predicate, rows.size.to_i64, {"x" => stats}, nil, schema) }
          scaled.literals(steps).each do |literal|
            context = {column.data_type.to_s, rows, literal}
            OPS.each do |op|
              predicate = P.new(P::Kind::Compare, column: "x", op: op, value: literal)
              expected = if op.eq?
                           # Engines may round the literal down.
                           rounded = steps // scaled.step * scaled.step
                           exact.all?(&.<(rounded)) || exact.all?(&.>(rounded))
                         else
                           exact.none? { |value| holds?(op, value <=> steps) }
                         end
              # `x != y` for a `y` between two values is not worth a look.
              expected = exact.empty? if op.neq? && steps % scaled.step != 0
              {context, op, prunes.call(predicate)}.should eq({context, op, expected})
              normalized = predicate.normalize_for_schema(schema)
              if literal.is_a?(Int) || steps % scaled.step == 0 || !(op.eq? || op.neq?)
                {context, op, prunes.call(normalized)}.should eq({context, op, expected})
              end
              negated = exact.none? { |value| holds?(op.negate, value <=> steps) }
              prunes.call(predicate.not).should be_false unless negated
            end
            present = exact.includes?(steps)
            prunes.call(P.in_list("x", [literal, nil])).should be_false if present
            prunes.call(P.not_in_list("x", [literal])).should be_false if exact.any?(&.!=(steps))
            filter.might_contain?(literal, column.data_type).should be_true if present
          end

          if scaled.decimal?
            float = steps / 1000
            OPS.each do |op|
              next unless exact.any? { |value| holds?(op, (value / 1000 <=> float) || 0) }
              prunes.call(P.new(P::Kind::Compare, column: "x", op: op, value: float)).should be_false
            end
            prunes.call(P.gt("x", 60_000.0)).should be_true
            prunes.call(P.in_list("x", [-60_000.0, 60_000.0_f32])).should be_true
          end
          selection.try(&.release)
          column.release
        end
      end
    end
  end

  it "describes decimals as unscaled Int128 and dates and times in their own unit" do
    with_checked_pool do |pool|
      TYPES.each do |scaled|
        column = scaled.build([3, nil, 1], pool)
        stats = Collector.collect_column(column)
        stats.min.should eq(1)
        stats.max.should eq(3)
        stats.min.is_a?(Int128).should eq(scaled.decimal?)
        column.release
      end
    end
  end

  it "widens the bounds of decimals beyond an Int128" do
    with_checked_pool do |pool|
      type = T.decimal256(76, 0)
      huge = Arrow::Int256.pow10(60)
      {
        {[huge, Arrow::Int256.new(5)], 5_i128, nil},
        {[-huge, Arrow::Int256.new(5)], nil, 5_i128},
        {[huge, huge], Int128::MAX, nil},
        {[-huge, -huge], nil, Int128::MIN},
      }.each do |values, min, max|
        column = Arrow::Int256Array.from_values(values, pool, type)
        stats = Collector.collect_column(column)
        {stats.min, stats.max}.should eq({min, max})
        column.release
      end
      schema = Arrow::Schema.new([Arrow::Field.new("x", type)])
      all_huge = {"x" => CS.new(min: Int128::MAX)}
      Pruner.can_prune?(P.lt("x", 5), 2_i64, all_huge, nil, schema).should be_true
      Pruner.can_prune?(P.gt("x", 5), 2_i64, all_huge, nil, schema).should be_false
      Pruner.can_prune?(P.lt("x", "1e60"), 2_i64, all_huge, nil, schema).should be_false
    end
  end

  it "describes half precision floats, fixed size binary and types without an order" do
    with_checked_pool do |pool|
      halves = Arrow::Float16Array.from_nullable([1.5, nil, Float64::NAN, -2.0].map { |v| v && Arrow::Float16.new(v) }, pool)
      Collector.collect_column(halves).should eq(CS.new(1_i64, -2.0_f32, 1.5_f32, nil, 1_i64))
      builder = Arrow::RunEndEncodedArrayBuilder.new(pool: pool)
      [2, 1, 70, 3].each { |count| builder.append_run(count) }
      runs = builder.finish(halves)
      Collector.collect_column(runs).should eq(CS.new(1_i64, -2.0_f32, 1.5_f32, nil, 70_i64))
      slice = runs.slice(1, 5)
      Collector.collect_column(slice).should eq(CS.new(1_i64, 1.5_f32, 1.5_f32, nil, 3_i64))
      runs.release
      slice.release

      fixed = Arrow::FixedSizeBinaryArray.from_nullable(["bb".to_slice, nil, "ba".to_slice, Bytes[0xFF, 0]], 2, pool)
      Collector.collect_column(fixed).should eq(CS.new(1_i64, "ba".to_slice, Bytes[0xFF, 0]))
      fixed.release

      union = Arrow::UnionArrayBuilder.new(T.union([Arrow::Field.new("i", T.int32)], Arrow::UnionMode::Sparse), pool: pool)
      3.times { union.append(0) }
      column = union.finish([Arrow::Int32Array.from_nullable([1, nil, 2], pool: pool)] of Arrow::ColumnArray)
      Collector.collect_column(column).should eq(CS.new(1_i64))
      column.release
    end
  end

  it "leaves the bounds of batches in another unit than the schema unknown" do
    with_checked_pool do |pool|
      column = ->(type : T, value : Int64) do
        schema = Arrow::Schema.new([Arrow::Field.new("x", type)])
        Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([value], pool, type)] of Arrow::ColumnArray)
      end
      {
        {T.timestamp(Unit::Second), T.timestamp(Unit::Millisecond), false},
        {T.timestamp(Unit::Second), T.timestamp(Unit::Second, "UTC"), true},
        {T.decimal64(18, 1), T.decimal64(18, 2), false},
        {T.decimal64(18, 1), T.decimal64(9, 1), true},
        {T.decimal64(18, 0), T.int64, false},
        {T.date64, T.int64, false},
      }.each do |first, second, comparable|
        batches = [column.call(first, 1_i64), column.call(second, 2_i64)]
        stats = Collector.collect(batches[0].schema, batches, distinct_counts: true)["x"]
        {first.to_s, second.to_s, stats.has_bounds?}.should eq({first.to_s, second.to_s, comparable})
        stats.distinct_count.should eq(comparable ? 2 : nil)
        stats.null_count.should eq(0)
        batches.each(&.release)
      end
    end
  end

  it "compares typed partition values with literals of every kind" do
    none = {} of String => CS
    prunes = ->(predicate : P, type : T, value : String) do
      schema = Arrow::Schema.new([Arrow::Field.new("x", type)])
      Pruner.can_prune?(predicate, 1_i64, none, {"x" => value.as(String?)}, schema)
    end
    prunes.call(P.eq("x", 12), T.decimal32(9, 2), "12.50").should be_true
    prunes.call(P.gt("x", 12), T.decimal32(9, 2), "12.50").should be_false
    prunes.call(P.eq("x", 12.5), T.decimal64(9, 2), "12.50").should be_false
    prunes.call(P.eq("x", 12.75), T.decimal64(9, 2), "12.50").should be_true
    prunes.call(P.lt("x", "01:00"), T.time32(Unit::Second), "00:59:59").should be_false
    prunes.call(P.lt("x", "00:59:58.5"), T.time32(Unit::Second), "00:59:59").should be_true
    prunes.call(P.eq("x", "2024-01-01"), T.date64, "2024-01-02").should be_true
    prunes.call(P.eq("x", "a"), T.dictionary(value_type: T.utf8_view), "b").should be_true
    prunes.call(P.gt("x", 1), T.float16, "0.5").should be_true
  end

  it "prunes by a single known bound" do
    low = {"x" => CS.new(min: 5)}
    high = {"x" => CS.new(max: 5)}
    {
      P.lt("x", 5) => {true, false}, P.lte("x", 5) => {false, false}, P.lte("x", 4) => {true, false},
      P.gt("x", 5) => {false, true}, P.gte("x", 5) => {false, false}, P.gte("x", 6) => {false, true},
      P.eq("x", 4) => {true, false}, P.eq("x", 6) => {false, true}, P.neq("x", 5) => {false, false},
      P.in_list("x", [3, 4]) => {true, false}, P.not_in_list("x", [5]) => {false, false},
    }.each do |predicate, expected|
      {predicate.to_s, Pruner.can_prune?(predicate, 9_i64, low), Pruner.can_prune?(predicate, 9_i64, high)}
        .should eq({predicate.to_s, *expected})
    end
    # Writers that let NaN into one bound may have lost values from the other.
    Pruner.can_prune?(P.lt("x", 1.0), 9_i64, {"x" => CS.new(min: 5.0, max: Float64::NAN)}).should be_false
    Pruner.can_prune?(P.gt("x", 9.0), 9_i64, {"x" => CS.new(min: Float64::NAN, max: 5.0)}).should be_false
  end
end

describe "Bloom filters of typed values" do
  it "hashes values as Parquet stores them" do
    hasher = Arrow::Stats::Hasher
    half = Arrow::Float16.new(1.5)
    hasher.hash_f16(half).should eq(hasher.hash_slice(Bytes[0x00, 0x3E]))
    {T.float16, T.fixed_size_binary(3), T.time32, T.time64}.each { |type| hasher.supported_type?(type).should be_true }
    {T.decimal128, T.decimal256, T.date64, T.list(T.int32)}.each { |type| hasher.supported_type?(type).should be_false }
  end

  it "answers for literals of every kind" do
    with_checked_pool do |pool|
      columns = {
        Arrow::Int32Array.from_values([1250], pool, T.decimal32(9, 2)),
        Arrow::Int8Array.from_values([-3_i8], pool: pool),
        Arrow::UInt64Array.from_values([UInt64::MAX], pool: pool),
        Arrow::Float32Array.from_values([0.1_f32], pool: pool),
        Arrow::Float16Array.from_values([Arrow::Float16.new(-0.0)], pool),
        Arrow::FixedSizeBinaryArray.from_values(["ab".to_slice], 2, pool),
        Arrow::BooleanArray.from_values([true], pool: pool),
        Arrow::Decimal128Array.from_values([5_i128], 9, 0, pool: pool),
      }
      answers = columns.map do |column|
        filter = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(10_i64)
        filter.insert_column(column)
        ->(literal : Arrow::PredicateValue) { filter.might_contain?(literal, column.data_type) }
      end
      decimal, tiny, wide, single, half, fixed, bool, unhashed = answers
      {decimal.call("12.5"), decimal.call(1250_i128), decimal.call(12.5), decimal.call("12.505")}.should eq({true, true, true, true})
      {decimal.call(1250), decimal.call("12.51"), decimal.call(Int64::MAX), decimal.call(nil)}.should eq({false, false, false, false})
      {tiny.call(-3_i64), tiny.call(-3.0), tiny.call("-3"), tiny.call(Float64::NAN)}.should eq({true, true, true, true})
      {tiny.call(-3.5), tiny.call(1e300), tiny.call(Int128::MAX), tiny.call(4_u8)}.should eq({false, false, false, false})
      {wide.call(UInt64::MAX), wide.call(UInt64::MAX.to_i128), wide.call(-1), wide.call(1e19)}.should eq({true, true, false, false})
      {single.call(0.1), single.call(0.1_f32), single.call(0.2), single.call(true)}.should eq({true, true, false, true})
      {half.call(0), half.call(0.0), half.call(1), half.call(Float32::NAN)}.should eq({true, true, false, true})
      {fixed.call("ab"), fixed.call("ab".to_slice), fixed.call("ac"), fixed.call(1)}.should eq({true, true, false, true})
      {bool.call(true), bool.call(false), bool.call("true")}.should eq({true, false, true})
      {unhashed.call(6_i128), unhashed.call(nil)}.should eq({true, false})
      columns.each(&.release)
    end
  end

  it "takes in and filters run-end encoded and half precision columns" do
    with_checked_pool do |pool|
      builder = Arrow::RunEndEncodedArrayBuilder.new(pool: pool)
      [2, 3, 1].each { |count| builder.append_run(count) }
      runs = builder.finish(Arrow::Float16Array.from_nullable([Arrow::Float16.new(-0.0), nil, Arrow::Float16.new(2)], pool))
      filter = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(100_i64)
      filter.insert_column(runs).should eq(3)
      probe = Arrow::Float16Array.from_nullable([0, nil, 1, 2, Float64::NAN].map { |v| v && Arrow::Float16.new(v) }, pool)
      hits = filter.filter_column(probe, pool: pool)
      hits.to_a.should eq([0, 3, 4])
      selection = Arrow::SelectionVector.from_indices([5_u32, 2_u32, 1_u32], pool: pool)
      by_run = filter.filter_column(runs, pool: pool)
      by_run.to_a.should eq([0, 1, 5])
      selected = filter.filter_column(runs, selection, pool: pool)
      selected.to_a.should eq([5, 1])

      ids = Arrow::Int32Array.from_values((0...6).to_a, pool, T.decimal32(9, 1))
      filter.insert_columns([ids, runs] of Arrow::ColumnArray).should eq(3)
      pairs = filter.filter_columns([ids, runs] of Arrow::ColumnArray, pool: pool)
      pairs.to_a.should eq([0, 1, 5])
      [runs, probe, hits, selection, by_run, selected, ids, pairs].each(&.release)
    end
  end
end

describe Arrow::Stats::DistinctSketch do
  it "counts the values of every layout" do
    with_checked_pool do |pool|
      distinct_count(Arrow::Float16Array.from_values([0.0, -0.0, 1.5, Float64::NAN, Float64::NAN].map { |v| Arrow::Float16.new(v) }, pool)).should eq(3)
      wide = [Arrow::Int256.pow10(50), -Arrow::Int256.pow10(50), Arrow::Int256.new(-1), Arrow::Int256.new(-1)]
      distinct_count(Arrow::Int256Array.from_values(wide, pool, T.decimal256(76, 0))).should eq(3)
      distinct_count(Arrow::FixedSizeBinaryArray.from_nullable(["ab".to_slice, nil, "ab".to_slice, "ba".to_slice], 2, pool)).should eq(2)
      distinct_count(Arrow::FixedSizeListArray.new(int32s([1, 2, 1, 2, 2, 1], pool), 2, 3)).should eq(2)

      builder = Arrow::RunEndEncodedArrayBuilder.new(pool: pool)
      4.times { builder.append_run(3) }
      distinct_count(builder.finish(int32s([1, nil, 1, 4], pool))).should eq(2)

      union = Arrow::UnionArrayBuilder.new(
        T.union([Arrow::Field.new("a", T.int32), Arrow::Field.new("b", T.int32)], Arrow::UnionMode::Sparse), pool: pool
      )
      [0, 0, 1, 1].each { |id| union.append(id) }
      distinct_count(union.finish([int32s([1, 1, 1, 1], pool), int32s([1, 1, 1, 2], pool)] of Arrow::ColumnArray)).should eq(3)
    end

    # As narrower decimals count, wherever they fit.
    Arrow::Stats::DistinctSketch.hash(Arrow::Int256.new(-7)).should eq(Arrow::Stats::DistinctSketch.hash(-7))
    Arrow::Stats::DistinctSketch.hash(Arrow::Int256.new(Int128::MIN)).should eq(Arrow::Stats::DistinctSketch.hash(Int128::MIN))
  end
end
