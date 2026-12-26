require "./spec_helper"

private alias CS = Arrow::Stats::ColumnStats
private alias P = Arrow::Predicate

private def prunes?(pred : Arrow::Predicate, stats : CS, rows : Int64 = 10_i64, schema : Arrow::Schema? = nil) : Bool
  Arrow::Stats::Pruner.can_prune?(pred, rows, {"x" => stats}, nil, schema)
end

describe "Statistics soundness" do
  it "keeps NaN rows that satisfy a negated range predicate" do
    st = CS.new(min: 1.0, max: 5.0, nan_count: 1_i64)
    # Every comparison with NaN except != is false, so its negation is true.
    prunes?(P.gt("x", 0.0).not, st).should be_false
    prunes?(P.gte("x", 0.0).not, st).should be_false
    prunes?(P.lt("x", 9.0).not, st).should be_false
    prunes?(P.lte("x", 9.0).not, st).should be_false
    prunes?(P.gt("x", 0.0).and(P.gt("x", -1.0)).not, st).should be_false
    # NOT (NaN != v) is false, and so is NaN IN (...).
    prunes?(P.neq("x", 9.0).not, st).should be_true
    prunes?(P.not_in_list("x", [9.0]).not, st).should be_true
    prunes?(P.gt("x", 0.0).not, CS.new(min: 1.0, max: 5.0)).should be_true
  end

  it "keeps chunks whose null or NaN count is unknown where such a row could match" do
    st = CS.new(null_count: nil, min: 5.0, max: 5.0, nan_count: nil)
    prunes?(P.is_null("x"), st).should be_false
    prunes?(P.is_not_null("x").not, st).should be_false
    prunes?(P.is_not_null("x"), st).should be_false
    prunes?(P.neq("x", 5.0), st).should be_false
    prunes?(P.not_in_list("x", [5.0]), st).should be_false
    prunes?(P.eq("x", 5.0).not, st).should be_false
    prunes?(P.lt("x", 6.0).not, st).should be_false
    prunes?(P.gt("x", 4.0).not, st).should be_false
    # NaN satisfies none of these.
    prunes?(P.eq("x", 6.0), st).should be_true
    prunes?(P.gt("x", 5.0), st).should be_true
    prunes?(P.gte("x", 6.0), st).should be_true
    prunes?(P.lt("x", 5.0), st).should be_true
    prunes?(P.in_list("x", [6.0]), st).should be_true
    # At least this many nulls, which already is every row.
    prunes?(P.is_not_null("x"), CS.new(null_count: 10_i64).merge(CS.new(null_count: nil, min: 1, max: 1))).should be_true
    prunes?(P.is_null("x"), CS.new(null_count: 0_i64, min: 1, max: 1)).should be_true
  end

  it "never prunes a decimal column whose range holds the literal, whatever its kind" do
    schema = Arrow::Schema.new([Arrow::Field.new("x", Arrow::DataType.decimal128(10, 2))])
    st = CS.new(min: 1000_i128, max: 1100_i128) # 10.00 to 11.00
    prunes?(P.eq("x", 10.5), st, schema: schema).should be_false
    prunes?(P.eq("x", 10.5), st).should be_false
    prunes?(P.lt("x", 11_i64), st, schema: schema).should be_false
    prunes?(P.in_list("x", [10.5, 10.25]), st, schema: schema).should be_false
    prunes?(P.gt("x", 1100_i128), st, schema: schema).should be_true
    prunes?(P.gt("x", 1099_i128), st, schema: schema).should be_false

    parts = {"x" => "10.50"} of String => String?
    none = {} of String => CS
    Arrow::Stats::Pruner.can_prune?(P.eq("x", 10.5), 1_i64, none, parts, schema).should be_false
    Arrow::Stats::Pruner.can_prune?(P.eq("x", 1051_i128), 1_i64, none, parts, schema).should be_true
  end

  it "drops a bound when merging with a side whose bound is unknown" do
    known = Arrow::Stats::TableStats.new(10_i64, {"x" => CS.new(min: 1, max: 5)})
    unknown = Arrow::Stats::TableStats.new(10_i64, {"x" => CS.new(null_count: 3_i64)})
    [known.merge(unknown), unknown.merge(known), unknown.merge(known).merge(known)].each do |merged|
      merged["x"].min.should be_nil
      merged["x"].max.should be_nil
      merged["x"].null_count.should eq(3_i64)
    end

    all_null = Arrow::Stats::TableStats.new(4_i64, {"x" => CS.new(null_count: 3_i64, nan_count: 1_i64)})
    all_null.merge(known)["x"].min.should eq(1)
    all_null.merge(known)["x"].max.should eq(5)
  end

  it "does not bring a bound back after merging incomparable types" do
    a = Arrow::Stats::TableStats.new(1_i64, {"x" => CS.new(min: 1, max: 1)})
    b = Arrow::Stats::TableStats.new(1_i64, {"x" => CS.new(min: "s", max: "s")})
    a.merge(b).merge(a)["x"].has_bounds?.should be_false
  end

  it "drops a column that one non-empty side has no statistics for" do
    a = Arrow::Stats::TableStats.new(10_i64, {"x" => CS.new(min: 1, max: 5)})
    b = Arrow::Stats::TableStats.new(10_i64)
    a.merge(b)["x"]?.should be_nil
    b.merge(a)["x"]?.should be_nil
    a.merge(Arrow::Stats::TableStats.new)["x"].max.should eq(5)
    Arrow::Stats::TableStats.new.merge(a)["x"].max.should eq(5)
  end

  it "counts dictionary rows that point at a null value as null" do
    with_checked_pool do |pool|
      values = Arrow::Utf8ViewArray.from_nullable(["a", nil], pool: pool)
      keys = Arrow::Int32Array.from_nullable([0, 1, nil, 1], pool: pool)
      dict = Arrow::DictionaryArray.new(keys, values)
      st = Arrow::Stats::Collector.collect_column(dict)
      st.null_count.should eq(3_i64)
      sel = Arrow::SelectionVector.from_indices([0_u32, 1_u32], pool: pool)
      Arrow::Stats::Collector.collect_column(dict, sel).null_count.should eq(1_i64)
      sel.release
      dict.release
    end
  end

  it "bounds a dictionary column by the values its rows refer to" do
    with_checked_pool do |pool|
      values = Arrow::Utf8ViewArray.from_nullable(["m", "a, unused", "z", nil, "c"], pool: pool)
      keys = Arrow::Int32Array.from_nullable([0, 2, nil, 4, 3], pool: pool)
      dict = Arrow::DictionaryArray.new(keys, values)
      Arrow::Stats::Collector.collect_column(dict).should eq(CS.new(2_i64, "c", "z"))
      sel = Arrow::SelectionVector.from_indices([0_u32, 3_u32], pool: pool)
      Arrow::Stats::Collector.collect_column(dict, sel).should eq(CS.new(0_i64, "c", "m"))
      sel.release
      dict.release

      floats = Arrow::Float64Array.from_values([1.5, Float64::NAN, 9.0], pool: pool)
      dict = Arrow::DictionaryArray.new(Arrow::Int32Array.from_values([1, 0, 1], pool: pool), floats)
      Arrow::Stats::Collector.collect_column(dict).should eq(CS.new(0_i64, 1.5, 1.5, nil, 2_i64))
      dict.release

      broken = Arrow::DictionaryArray.new(
        Arrow::Int32Array.from_values([7], pool: pool), Arrow::Int64Array.from_values([1_i64], pool: pool)
      )
      expect_raises(Arrow::Error) { Arrow::Stats::Collector.collect_column(broken) }
      broken.release
    end
    decimals = Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.decimal128(10, 2))
    schema = Arrow::Schema.new([Arrow::Field.new("x", decimals)])
    prunes?(P.eq("x", 10.5), CS.new(min: 1000_i128, max: 1100_i128), schema: schema).should be_false
  end

  it "collects the first of two columns with the same name" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([
        Arrow::Field.new("x", Arrow::DataType.int64),
        Arrow::Field.new("x", Arrow::DataType.int64),
      ])
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_nullable([nil, 7_i64], pool: pool),
        Arrow::Int64Array.from_nullable([nil, 9_i64], pool: pool),
      ] of Arrow::ColumnArray)
      stats = Arrow::Stats::Collector.collect(schema, [batch])
      stats["x"].null_count.should eq(1_i64)
      stats["x"].max.should eq(7_i64)
      Arrow::Stats::Pruner.can_prune?(P.eq("x", 7_i64), stats.row_count, stats.columns).should be_false
      batch.release
    end
  end
end

describe "SplitBlockBloomFilter soundness" do
  it "finds zero whatever its sign and never rules out NaN" do
    with_checked_pool do |pool|
      sbbf = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(1_000_i64)
      sbbf.insert(-0.0)
      sbbf.might_contain?(0.0).should be_true
      sbbf.might_contain?(Float64::NAN).should be_true
      f32 = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(1_000_i64)
      f32.insert(0.0_f32)
      f32.might_contain?(-0.0_f32).should be_true

      col = Arrow::Float64Array.from_values([0.0, 3.5, -0.0], pool: pool)
      hits = sbbf.filter_column(col, pool: pool)
      hits.to_a.should eq([0_u32, 2_u32])
      hits.release
      col.release
    end
  end

  it "matches zeros of either sign in composite keys" do
    with_checked_pool do |pool|
      ids = Arrow::Int32Array.from_values([1, 1], pool: pool)
      neg = Arrow::Float64Array.from_values([-0.0, -0.0], pool: pool)
      pos = Arrow::Float64Array.from_values([0.0, 0.0], pool: pool)
      sbbf = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(1_000_i64)
      sbbf.insert_columns([ids, neg] of Arrow::ColumnArray)
      hits = sbbf.filter_columns([ids, pos] of Arrow::ColumnArray, pool: pool)
      hits.length.should eq(2)
      [hits, ids, neg, pos].each(&.release)
    end
  end

  it "keeps every non-null row of a type it cannot hash" do
    with_checked_pool do |pool|
      ids = Arrow::Int32Array.from_values([1, 2, 3], pool: pool)
      dec = Arrow::Decimal128Array.from_nullable([1_i128, nil, 3_i128], 10, 2, pool: pool)
      sbbf = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(100_i64)
      sbbf.insert_column(dec)
      one = sbbf.filter_column(dec, pool: pool)
      one.to_a.should eq([0_u32, 2_u32])
      sbbf.insert_columns([ids, dec] of Arrow::ColumnArray)
      two = sbbf.filter_columns([ids, dec] of Arrow::ColumnArray, pool: pool)
      (two.to_a & [0_u32, 2_u32]).should eq([0_u32, 2_u32])
      [one, two, ids, dec].each(&.release)
    end
  end

  it "caps the size for a huge distinct count" do
    max = Arrow::Stats::SplitBlockBloomFilter::MAX_BYTES
    Arrow::Stats::SplitBlockBloomFilter.optimal_num_bytes(Int64::MAX, 0.0001).should eq(max)
  end
end

describe "Statistics of numbers" do
  it "finds the extremes among nulls, NaNs, slices and selections of every length" do
    with_checked_pool do |pool|
      random = Random.new(11)
      {1, 7, 8, 9, 63, 64, 65, 130, 200}.each do |count|
        {0.0, 0.2, 0.97, 1.0}.each do |null_share|
          ints = Array.new(count) { random.rand < null_share ? nil : random.rand(Int32) }
          floats = Array.new(count) do
            next if random.rand < null_share
            random.rand(4) == 0 ? Float32::NAN : (random.rand(Int32) / 1000).to_f32
          end
          int_column = Arrow::Int32Array.from_nullable(ints, pool: pool)
          float_column = Arrow::Float32Array.from_nullable(floats, pool: pool)
          offset = random.rand(count)
          length = random.rand(1..count - offset)
          rows = Array.new(count) { random.rand(count) }
          selection = Arrow::SelectionVector.from_indices(rows.map(&.to_u32), pool: pool)
          int_slice, float_slice = int_column.slice(offset, length), float_column.slice(offset, length)
          [
            {ints, floats, Arrow::Stats::Collector.collect_column(int_column), Arrow::Stats::Collector.collect_column(float_column)},
            {ints[offset, length], floats[offset, length], Arrow::Stats::Collector.collect_column(int_slice), Arrow::Stats::Collector.collect_column(float_slice)},
            {rows.map { |row| ints[row] }, rows.map { |row| floats[row] }, Arrow::Stats::Collector.collect_column(int_column, selection), Arrow::Stats::Collector.collect_column(float_column, selection)},
          ].each do |(int_values, float_values, int_stats, float_stats)|
            int_stats.should eq(CS.new(int_values.count(nil).to_i64, int_values.compact.min?, int_values.compact.max?))
            numbers = float_values.compact.reject(&.nan?)
            float_stats.should eq(CS.new(
              float_values.count(nil).to_i64, numbers.min?, numbers.max?, nil, (float_values.compact.size - numbers.size).to_i64
            ))
          end
          [int_column, float_column, int_slice, float_slice, selection].each(&.release)
        end
      end

      infinite = Arrow::Float64Array.from_values([Float64::INFINITY, Float64::INFINITY], pool: pool)
      Arrow::Stats::Collector.collect_column(infinite).should eq(CS.new(0_i64, Float64::INFINITY, Float64::INFINITY))
      infinite.release
    end
  end
end
