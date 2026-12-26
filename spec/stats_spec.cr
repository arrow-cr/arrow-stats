require "./spec_helper"

describe Arrow::Stats::ColumnStats do
  it "tracks nulls and merges bounds soundly" do
    s1 = Arrow::Stats::ColumnStats.new(null_count: 2_i64, min: 10_i64, max: 50_i64, nan_count: 1_i64)
    s2 = Arrow::Stats::ColumnStats.new(null_count: 3_i64, min: -5_i64, max: 40_i64, nan_count: 2_i64)

    s1.has_nulls?.should be_true
    s1.all_null?(2_i64).should be_true
    s1.all_null?(3_i64).should be_false
    s1.all_null?(0_i64).should be_false

    merged = s1.merge(s2)
    merged.null_count.should eq(5_i64)
    merged.min.should eq(-5_i64)
    merged.max.should eq(50_i64)
    merged.nan_count.should eq(3_i64)
    merged.distinct_count.should be_nil

    # Four nulls among an unknown number of rows, so there may be other values.
    unbounded = Arrow::Stats::ColumnStats.new(null_count: 4_i64)
    [unbounded.merge(s1), s1.merge(unbounded)].each do |m2|
      m2.null_count.should eq(6_i64)
      m2.min.should be_nil
      m2.max.should be_nil
    end
    m3 = unbounded.merge(s1, 4_i64, 10_i64)
    m3.min.should eq(10_i64)
    m3.max.should eq(50_i64)
  end

  it "keeps the other side when merging with the statistics of no rows" do
    empty = Arrow::Stats::ColumnStats.new
    empty.empty?.should be_true
    some = Arrow::Stats::ColumnStats.new(null_count: nil, min: 1, max: 2, distinct_count: 2_i64)
    some.empty?.should be_false
    empty.merge(some).should eq(some)
    some.merge(empty).should eq(some)
    empty.merge(empty).empty?.should be_true
    Arrow::Stats::ColumnStats.new(null_count: 0_i64).merge(some).min.should be_nil
  end

  it "keeps counts unknown through a merge" do
    known = Arrow::Stats::ColumnStats.new(null_count: 2_i64, min: 1.0, max: 2.0, nan_count: 3_i64)
    unknown = Arrow::Stats::ColumnStats.new(null_count: nil, min: 0.0, max: 1.0, nan_count: nil)
    [known.merge(unknown), unknown.merge(known, 10_i64, 10_i64)].each do |merged|
      merged.null_count.should eq(2_i64) # The least there may be.
      merged.null_count_known?.should be_false
      merged.nan_count.should eq(3_i64)
      merged.nan_count_known?.should be_false
      merged.min.should eq(0.0)
      merged.max.should eq(2.0)
    end
    unknown.has_nulls?.should be_false
    unknown.may_have_nulls?.should be_true
    unknown.may_have_nans?.should be_true
    known.merge(known).null_count_known?.should be_true

    huge = Arrow::Stats::ColumnStats.new(null_count: Int64::MAX, nan_count: 1_i64)
    huge.merge(huge).null_count.should eq(Int64::MAX)
    huge.merge(huge).null_count_known?.should be_false
    Arrow::Stats::ColumnStats.new(null_count: -1_i64).null_count_known?.should be_false
    expect_raises(Arrow::ArithmeticError) do
      Arrow::Stats::TableStats.new(Int64::MAX).merge(Arrow::Stats::TableStats.new(1_i64))
    end
  end

  it "takes what a format reports without trusting it too far" do
    float = Arrow::DataType.float64
    stats = Arrow::Stats::ColumnStats.reported(float, min: 1.0, max: 2.0, null_count: 0_i64)
    stats.nan_count_known?.should be_false
    stats.null_count_known?.should be_true
    Arrow::Stats::ColumnStats.reported(float, min: 1.0, max: 2.0, null_count: 0_i64, nan_count: 0_i64).may_have_nans?.should be_false
    Arrow::Stats::ColumnStats.reported(float, min: 1.0, max: Float64::NAN, null_count: 0_i64).min.should be_nil
    Arrow::Stats::ColumnStats.reported(float, min: 2.0, max: 1.0, null_count: 0_i64).has_bounds?.should be_false

    int = Arrow::Stats::ColumnStats.reported(Arrow::DataType.int32, min: 1, max: 1, null_count: nil, distinct_count: -1_i64)
    int.may_have_nans?.should be_false
    int.may_have_nulls?.should be_true
    int.distinct_count.should be_nil
    int.min.should eq(1)
  end
end

describe Arrow::Stats::Collector do
  it "collects stats for all Arrow column types with zero memory leaks" do
    with_checked_pool do |pool|
      i8 = Arrow::Int8Array.from_nullable([-10_i8, nil, 12_i8], pool: pool)
      i16 = Arrow::Int16Array.from_values([300_i16, -200_i16, 100_i16], pool: pool)
      i32 = Arrow::Int32Array.from_values([5, 1, 9], pool: pool)
      i64 = Arrow::Int64Array.from_nullable([nil, 1000_i64, -500_i64], pool: pool)
      u8 = Arrow::UInt8Array.from_values([200_u8, 5_u8, 255_u8], pool: pool)
      u16 = Arrow::UInt16Array.from_values([10_u16, 65000_u16, 42_u16], pool: pool)
      u32 = Arrow::UInt32Array.from_values([7_u32, 3_u32, 99_u32], pool: pool)
      u64 = Arrow::UInt64Array.from_nullable([UInt64::MAX, nil, 0_u64], pool: pool)
      f32 = Arrow::Float32Array.from_nullable([Float32::NAN, 1.5_f32, -2.5_f32], pool: pool)
      f64 = Arrow::Float64Array.from_nullable([nil, Float64::NAN, 42.25_f64], pool: pool)
      bool_all_true = Arrow::BooleanArray.from_values([true, true, true], pool: pool)
      bool_mixed = Arrow::BooleanArray.from_nullable([nil, false, true], pool: pool)
      str = Arrow::Utf8ViewArray.from_nullable(["zebra_very_long_out_of_line_string", nil, "alpha"], pool: pool)
      bin = Arrow::BinaryViewArray.from_nullable([Bytes[0x10, 0x20], "a_very_long_binary_payload_over_12".to_slice, nil], pool: pool)
      dec = Arrow::Decimal128Array.from_nullable([-12345_i128, nil, 999999_i128], precision: 18, scale: 2, pool: pool)
      nul = Arrow::NullColumnArray.new(3)

      begin
        Arrow::Stats::Collector.collect_column(i8).should eq(Arrow::Stats::ColumnStats.new(1_i64, -10_i8, 12_i8))
        Arrow::Stats::Collector.collect_column(i16).should eq(Arrow::Stats::ColumnStats.new(0_i64, -200_i16, 300_i16))
        Arrow::Stats::Collector.collect_column(i32).should eq(Arrow::Stats::ColumnStats.new(0_i64, 1, 9))
        Arrow::Stats::Collector.collect_column(i64).should eq(Arrow::Stats::ColumnStats.new(1_i64, -500_i64, 1000_i64))
        Arrow::Stats::Collector.collect_column(u8).should eq(Arrow::Stats::ColumnStats.new(0_i64, 5_u8, 255_u8))
        Arrow::Stats::Collector.collect_column(u16).should eq(Arrow::Stats::ColumnStats.new(0_i64, 10_u16, 65000_u16))
        Arrow::Stats::Collector.collect_column(u32).should eq(Arrow::Stats::ColumnStats.new(0_i64, 3_u32, 99_u32))
        Arrow::Stats::Collector.collect_column(u64).should eq(Arrow::Stats::ColumnStats.new(1_i64, 0_u64, UInt64::MAX))

        s_f32 = Arrow::Stats::Collector.collect_column(f32)
        s_f32.null_count.should eq(0_i64)
        s_f32.nan_count.should eq(1_i64)
        s_f32.min.should eq(-2.5_f32)
        s_f32.max.should eq(1.5_f32)

        s_f64 = Arrow::Stats::Collector.collect_column(f64)
        s_f64.null_count.should eq(1_i64)
        s_f64.nan_count.should eq(1_i64)
        s_f64.min.should eq(42.25_f64)
        s_f64.max.should eq(42.25_f64)

        Arrow::Stats::Collector.collect_column(bool_all_true).should eq(Arrow::Stats::ColumnStats.new(0_i64, true, true))
        Arrow::Stats::Collector.collect_column(bool_mixed).should eq(Arrow::Stats::ColumnStats.new(1_i64, false, true))

        s_str = Arrow::Stats::Collector.collect_column(str)
        s_str.null_count.should eq(1_i64)
        s_str.min.should eq("alpha")
        s_str.max.should eq("zebra_very_long_out_of_line_string")

        s_bin = Arrow::Stats::Collector.collect_column(bin)
        s_bin.null_count.should eq(1_i64)
        s_bin.min.should eq(Bytes[0x10, 0x20])
        s_bin.max.should eq("a_very_long_binary_payload_over_12".to_slice)

        s_dec = Arrow::Stats::Collector.collect_column(dec)
        s_dec.null_count.should eq(1_i64)
        s_dec.min.should eq(-12345_i128)
        s_dec.max.should eq(999999_i128)

        s_nul = Arrow::Stats::Collector.collect_column(nul)
        s_nul.null_count.should eq(3_i64)
        s_nul.min.should be_nil
        s_nul.max.should be_nil
      ensure
        i8.release; i16.release; i32.release; i64.release
        u8.release; u16.release; u32.release; u64.release
        f32.release; f64.release; bool_all_true.release; bool_mixed.release
        str.release; bin.release; dec.release; nul.release
      end
    end
  end

  it "respects RecordBatch#selection and merges across multiple batches" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64),
        Arrow::Field.new("name", Arrow::DataType.utf8_view),
        Arrow::Field.new("score", Arrow::DataType.float64),
      ])

      # Batch 1: physical [1, 100, 50, 999], filtered to indices [0, 2] -> [1, 50]
      b1_id = Arrow::Int64Array.from_values([1_i64, 100_i64, 50_i64, 999_i64], pool: pool)
      b1_name = Arrow::Utf8ViewArray.from_values(["b_mid", "aaa_excluded", "m_mid", "zzz_excluded"], pool: pool)
      b1_score = Arrow::Float64Array.from_values([10.0, Float64::NAN, 20.0, 999.0], pool: pool)
      sel = Arrow::SelectionVector.from_indices([0_u32, 2_u32], pool: pool)
      b1 = Arrow::RecordBatch.new(schema, [b1_id, b1_name, b1_score] of Arrow::ColumnArray, selection: sel)

      # Batch 2: unfiltered [25, nil]
      b2_id = Arrow::Int64Array.from_nullable([25_i64, nil], pool: pool)
      b2_name = Arrow::Utf8ViewArray.from_nullable(["c_two", nil], pool: pool)
      b2_score = Arrow::Float64Array.from_nullable([Float64::NAN, 5.0], pool: pool)
      b2 = Arrow::RecordBatch.new(schema, [b2_id, b2_name, b2_score] of Arrow::ColumnArray)

      begin
        stats = Arrow::Stats::Collector.collect(schema, [b1, b2])
        stats.row_count.should eq(4_i64)

        id_st = stats["id"]
        id_st.min.should eq(1_i64)
        id_st.max.should eq(50_i64)
        id_st.null_count.should eq(1_i64)

        name_st = stats["name"]
        name_st.min.should eq("b_mid")
        name_st.max.should eq("m_mid")
        name_st.null_count.should eq(1_i64)

        score_st = stats["score"]
        score_st.min.should eq(5.0)
        score_st.max.should eq(20.0)
        score_st.nan_count.should eq(1_i64) # Excluded NaN in batch 1 must not be counted!
        score_st.null_count.should eq(0_i64)
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "handles empty arrays, all-null arrays, all-NaN arrays, ConstantArray, and inline/empty views" do
    with_checked_pool do |pool|
      empty_i64 = Arrow::Int64Array.from_values([] of Int64, pool: pool)
      all_null_i32 = Arrow::Int32Array.from_nullable([nil, nil, nil], pool: pool)
      all_nan_f64 = Arrow::Float64Array.from_values([Float64::NAN, Float64::NAN], pool: pool)
      bool_false = Arrow::BooleanArray.from_values([false, false], pool: pool)
      empty_str = Arrow::Utf8ViewArray.from_values(["", "a", ""], pool: pool)
      c_val = Arrow::ConstantArray.new(Arrow::Int64Array.from_values([77_i64], pool: pool), 5)
      c_null = Arrow::ConstantArray.new(Arrow::Int64Array.from_nullable([nil], pool: pool), 4)
      c_nan = Arrow::ConstantArray.new(Arrow::Float64Array.from_values([Float64::NAN], pool: pool), 3)

      begin
        Arrow::Stats::Collector.collect_column(empty_i64).should eq(Arrow::Stats::ColumnStats.new)
        Arrow::Stats::Collector.collect_column(all_null_i32).should eq(Arrow::Stats::ColumnStats.new(null_count: 3_i64))

        nan_st = Arrow::Stats::Collector.collect_column(all_nan_f64)
        nan_st.null_count.should eq(0_i64)
        nan_st.nan_count.should eq(2_i64)
        nan_st.min.should be_nil
        nan_st.max.should be_nil

        Arrow::Stats::Collector.collect_column(bool_false).should eq(Arrow::Stats::ColumnStats.new(0_i64, false, false))
        Arrow::Stats::Collector.collect_column(empty_str).should eq(Arrow::Stats::ColumnStats.new(0_i64, "", "a"))
        Arrow::Stats::Collector.collect_column(c_val).should eq(Arrow::Stats::ColumnStats.new(0_i64, 77_i64, 77_i64))
        Arrow::Stats::Collector.collect_column(c_null).should eq(Arrow::Stats::ColumnStats.new(null_count: 4_i64))
        Arrow::Stats::Collector.collect_column(c_nan).should eq(Arrow::Stats::ColumnStats.new(null_count: 0_i64, nan_count: 3_i64))
      ensure
        empty_i64.release
        all_null_i32.release
        all_nan_f64.release
        bool_false.release
        empty_str.release
        c_val.release
        c_null.release
        c_nan.release
      end
    end
  end
end

describe Arrow::Stats::Pruner do
  schema = Arrow::Schema.new([
    Arrow::Field.new("id", Arrow::DataType.int64),
    Arrow::Field.new("region", Arrow::DataType.utf8_view),
    Arrow::Field.new("date", Arrow::DataType.date32),
    Arrow::Field.new("val", Arrow::DataType.float64),
    Arrow::Field.new("const_col", Arrow::DataType.int32),
    Arrow::Field.new("all_null", Arrow::DataType.int64),
  ])

  cols = {
    "id"        => Arrow::Stats::ColumnStats.new(null_count: 0_i64, min: 10_i64, max: 20_i64),
    "region"    => Arrow::Stats::ColumnStats.new(null_count: 2_i64, min: "eu", max: "us"),
    "val"       => Arrow::Stats::ColumnStats.new(null_count: 0_i64, min: 1.0, max: 5.0, nan_count: 1_i64),
    "const_col" => Arrow::Stats::ColumnStats.new(null_count: 0_i64, min: 7, max: 7),
    "all_null"  => Arrow::Stats::ColumnStats.new(null_count: 100_i64),
  }

  it "prunes comparison operators soundly" do
    # id in [10, 20]
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("id", 9), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("id", 10), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("id", 20), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("id", 21), 100_i64, cols).should be_true

    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.lt("id", 10), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.lt("id", 11), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.lte("id", 9), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.lte("id", 10), 100_i64, cols).should be_false

    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.gt("id", 20), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.gt("id", 19), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.gte("id", 21), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.gte("id", 20), 100_i64, cols).should be_false

    # NEQ prunes only when min == max == target (or all-null)
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.neq("id", 10), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.neq("const_col", 7), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.neq("const_col", 8), 100_i64, cols).should be_false

    # All-null column prunes any non-null comparison
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("all_null", 1), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.neq("all_null", 1), 100_i64, cols).should be_true
  end

  it "handles NaN soundly during pruning" do
    # val in [1.0, 5.0] with nan_count = 1
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("val", 10.0), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.lt("val", 1.0), 100_i64, cols).should be_true
    # Must NOT prune !=, >, >= when NaN is present
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.gt("val", 10.0), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.gte("val", 10.0), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.neq("val", 1.0), 100_i64, cols).should be_false
  end

  it "prunes IS NULL and IS NOT NULL accurately" do
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_null("id"), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_null("region"), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_null("all_null"), 100_i64, cols).should be_false

    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_not_null("all_null"), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_not_null("region"), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_not_null("id"), 100_i64, cols).should be_false
  end

  it "prunes IN, NOT IN, AND, OR, NOT, and AlwaysFalse soundly" do
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.always_false, 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.always_false.not, 100_i64, cols).should be_false

    # IN list
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.in_list("id", [] of Arrow::PredicateValue), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.in_list("id", [1, 5, 25]), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.in_list("id", [1, 15, 25]), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.in_list("id", [1, nil] of Arrow::PredicateValue), 100_i64, cols).should be_true

    # NOT IN list
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.not_in_list("const_col", [5, 7, 9]), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.not_in_list("const_col", [5, 8]), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.not_in_list("const_col", [] of Arrow::PredicateValue), 100_i64, cols).should be_false

    # AND / OR
    p_pruned = Arrow::Predicate.lt("id", 5)
    p_kept = Arrow::Predicate.eq("id", 15)
    Arrow::Stats::Pruner.can_prune?(p_pruned.and(p_kept), 100_i64, cols).should be_true
    Arrow::Stats::Pruner.can_prune?(p_pruned.or(p_kept), 100_i64, cols).should be_false
    Arrow::Stats::Pruner.can_prune?(p_pruned.or(Arrow::Predicate.gt("id", 50)), 100_i64, cols).should be_true

    # NOT with De Morgan laws
    # NOT (id >= 10) => id < 10 -> pruned
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.gte("id", 10).not, 100_i64, cols).should be_true
    # NOT (id >= 15) => id < 15 -> not pruned (10..14 match)
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.gte("id", 15).not, 100_i64, cols).should be_false
    # NOT (id IS NOT NULL) => id IS NULL -> pruned (id has 0 nulls)
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_not_null("id").not, 100_i64, cols).should be_true
    # NOT (all_null IS NULL) => all_null IS NOT NULL -> pruned
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_null("all_null").not, 100_i64, cols).should be_true
    # NOT (id >= 10 AND const_col = 7) => (id < 10) OR (const_col != 7) -> both prune => pruned!
    Arrow::Stats::Pruner.can_prune?(
      Arrow::Predicate.gte("id", 10).and(Arrow::Predicate.eq("const_col", 7)).not,
      100_i64,
      cols
    ).should be_true
    # NOT (id >= 10 OR id = 999) => (id < 10) AND (id != 999) -> left prunes => pruned!
    Arrow::Stats::Pruner.can_prune?(
      Arrow::Predicate.gte("id", 10).or(Arrow::Predicate.eq("id", 999)).not,
      100_i64,
      cols
    ).should be_true
    # Double negation
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.lt("id", 5).not.not, 100_i64, cols).should be_true
  end

  it "prunes using typed partition values including NULL partitions and Date32" do
    pvals = {"region" => "us", "date" => "2024-01-15", "missing_part" => nil} of String => String?

    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("region", "eu"), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals, schema).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("region", "us"), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals, schema).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.neq("region", "us"), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals, schema).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_null("region"), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals, schema).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_not_null("region"), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals, schema).should be_false

    # NULL partition value
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_null("missing_part"), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals, schema).should be_false
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.is_not_null("missing_part"), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals, schema).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("missing_part", "x"), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals, schema).should be_true

    # Date32 partition pruning
    jan15 = Arrow::Predicate.parse_partition_value("2024-01-15", Arrow::DataType.date32).as(Int32)
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.gt("date", jan15), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals, schema).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.gte("date", jan15), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals, schema).should be_false

    # can_prune_all?
    Arrow::Stats::Pruner.can_prune_all?(
      [Arrow::Predicate.eq("region", "us"), Arrow::Predicate.gt("date", jan15)],
      100_i64,
      {} of String => Arrow::Stats::ColumnStats,
      pvals,
      schema
    ).should be_true

    # Partition pruning without schema (inferred from target type)
    pvals_num = {"year" => "2024"} of String => String?
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("year", 2025), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals_num).should be_true
    Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("year", 2024), 100_i64, {} of String => Arrow::Stats::ColumnStats, pvals_num).should be_false

    # Exact cross-type int/float bounds check beyond 2^53
    two_53 = 1_i64 << 53
    Arrow::Stats::Pruner.can_prune_bounds?(Arrow::PredicateOp::Eq, two_53 + 1, two_53.to_f64, two_53.to_f64).should be_true
    Arrow::Stats::Pruner.can_prune_bounds?(Arrow::PredicateOp::Eq, nil, 1, 10).should be_false
  end
end

describe Arrow::Stats::ReadMetrics do
  it "accumulates counters atomically across concurrent fibers and resets cleanly" do
    metrics = Arrow::Stats::ReadMetrics.new
    done = Channel(Nil).new(8)

    8.times do
      spawn do
        100.times do
          metrics.record_files_total
          metrics.record_files_pruned
          metrics.record_files_read
          metrics.record_row_groups_read
          metrics.record_row_groups_pruned
          metrics.record_stripes_read
          metrics.record_stripes_pruned
          metrics.record_bloom_pruned
          metrics.record_rows_read(10)
          metrics.record_bytes_read(64)
        end
        done.send(nil)
      end
    end

    8.times { done.receive }

    metrics.files_total.should eq(800_i64)
    metrics.files_pruned.should eq(800_i64)
    metrics.files_read.should eq(800_i64)
    metrics.row_groups_read.should eq(800_i64)
    metrics.row_groups_pruned.should eq(800_i64)
    metrics.stripes_read.should eq(800_i64)
    metrics.stripes_pruned.should eq(800_i64)
    metrics.bloom_pruned.should eq(800_i64)
    metrics.rows_read.should eq(8_000_i64)
    metrics.bytes_read.should eq(51_200_i64)

    other = Arrow::Stats::ReadMetrics.new
    other.record_stripe_read(3)
    other.record_stripe_pruned(5)
    other.record_rows_read(42)
    metrics.merge(other)
    metrics.stripes_read.should eq(803_i64)
    metrics.stripes_pruned.should eq(805_i64)
    metrics.rows_read.should eq(8_042_i64)
    metrics.to_s.should contain("stripes_read=803")
    metrics.to_s.should contain("stripes_pruned=805")

    metrics.reset
    metrics.files_total.should eq(0_i64)
    metrics.stripes_read.should eq(0_i64)
    metrics.stripes_pruned.should eq(0_i64)
    metrics.rows_read.should eq(0_i64)
    metrics.bytes_read.should eq(0_i64)
  end
end
