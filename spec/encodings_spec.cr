require "./spec_helper"

private alias Row = Int64 | Float64 | String | Nil

private class Layouts
  def initialize(@rng : Random, @pool : Arrow::MemoryPool)
  end

  def rows(kind : Int32, count : Int32) : Array(Row)
    Array(Row).new(count) do
      next nil if @rng.rand(4) == 0
      case kind
      when 0 then @rng.rand(-5_i64..5_i64)
      when 1 then [Float64::NAN, -0.0, 0.0, 1.5, -2.5, Float64::INFINITY].sample(@rng)
      else        ["", "a", "a value of more than twelve bytes", "a value of more than twelve bytes, too", "ab\u{e9}"].sample(@rng)
      end
    end
  end

  # A column of `rows` in up to `depth` layers of dictionaries, runs, and slices.
  def build(rows : Array(Row), kind : Int32, depth : Int32) : Arrow::ColumnArray
    return plain(rows, kind) if depth == 0
    case @rng.rand(3)
    when 0
      entries = rows.uniq { |row| row.is_a?(Float64) ? row.unsafe_as(UInt64) : row } + rows.sample(2, @rng)
      entries.shuffle!(@rng)
      keys = rows.map { |row| row.nil? && @rng.next_bool ? nil : index(entries, row) }
      Arrow::DictionaryArray.new(Arrow::Int32Array.from_nullable(keys, pool: @pool), build(entries, kind, depth - 1))
    when 1
      builder = Arrow::RunEndEncodedArrayBuilder.new(pool: @pool)
      runs = [] of Row
      start = 0
      rows.each_with_index do |row, i|
        next unless i + 1 == rows.size || !same?(rows[i + 1], row) || @rng.rand(5) == 0
        builder.append_run(i + 1 - start)
        runs << row
        start = i + 1
      end
      builder.finish(build(runs, kind, depth - 1))
    else
      whole = build(rows(kind, 3) + rows + rows(kind, 2), kind, depth - 1)
      begin
        whole.slice(3, rows.size)
      ensure
        whole.release
      end
    end
  end

  private def index(entries : Array(Row), row : Row) : Int32
    entries.index! { |entry| same?(entry, row) }
  end

  private def same?(a : Row, b : Row) : Bool
    return a.unsafe_as(UInt64) == b.unsafe_as(UInt64) if a.is_a?(Float64) && b.is_a?(Float64)
    a == b
  end

  private def plain(rows : Array(Row), kind : Int32) : Arrow::ColumnArray
    case kind
    when 0 then Arrow::Int64Array.from_nullable(rows.map(&.as(Int64?)), pool: @pool)
    when 1 then Arrow::Float64Array.from_nullable(rows.map(&.as(Float64?)), pool: @pool)
    else        Arrow::Utf8ViewArray.from_nullable(rows.map(&.as(String?)), pool: @pool)
    end
  end
end

describe "Statistics of encoded columns" do
  it "describes nested dictionaries, runs, slices, and selections like the rows they stand for" do
    rng = Random.new(20)
    pool = Arrow::MemoryPool.new
    layouts = Layouts.new(rng, pool)
    600.times do |round|
      kind = round % 3
      rows = layouts.rows(kind, rng.rand(1..90))
      column = layouts.build(rows, kind, rng.rand(0..3))
      # With repeats, and in any order.
      picked = rng.next_bool ? Array.new(rng.rand(0..100)) { rng.rand(rows.size).to_u32 } : nil
      selection = picked.try { |indices| Arrow::SelectionVector.from_indices(indices) }
      seen = picked ? picked.map { |i| rows[i] } : rows

      values = seen.compact
      numbers = values.reject { |value| value.is_a?(Float64) && value.nan? }
      stats = Arrow::Stats::Collector.collect_column(column, selection)
      {round, stats.null_count, stats.nan_count}.should eq({round, seen.count(&.nil?), values.size - numbers.size})
      sorted = numbers.sort { |a, b| Arrow::Predicate.compare_values(a, b).not_nil! }
      {round, stats.min, stats.max}.should eq({round, sorted.first?, sorted.last?})

      sketch = Arrow::Stats::DistinctSketch.new
      sketch.insert_column(column, selection)
      expected = Arrow::Stats::DistinctSketch.new
      values.each { |value| expected.insert(value) }
      {round, sketch}.should eq({round, expected})

      filter = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(100_i64)
      filter.insert_column(column, selection).should eq(values.size)
      values.each { |value| filter.might_contain?(value, column.data_type).should be_true }
      kept = filter.filter_column(column, selection, pool)
      kept.length.should eq(values.size)
      kept.release

      selection.try(&.release)
      column.release
    end
    pool.trim_cache
    pool.used_bytes.should eq(0)
  end
end
