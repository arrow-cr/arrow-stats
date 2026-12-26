require "./spec_helper"
require "arrow-buffer/arrow/eager_gc"

# A column that nothing else refers to may be collected while it is read, together with
# its memory. Only optimised builds do so (`crystal spec --release`).

private module Temporary
  # Not inlined, or the caller may still have the address of the result on its stack.
  @[NoInline]
  def self.batch(pool : Arrow::MemoryPool) : Arrow::RecordBatch
    numbers = Arrow::Int64Array.from_nullable(Array(Int64?).new(300) { |i| i % 5 == 0 ? nil : i.to_i64 }, pool: pool)
    floats = Arrow::Float64Array.from_nullable(Array(Float64?).new(300) { |i| i % 7 == 0 ? nil : i / 4 }, pool: pool)
    decimals = Arrow::Decimal128Array.from_nullable(Array(Int128?).new(300) { |i| i % 5 == 0 ? nil : i.to_i128 }, 20, 2, pool: pool)
    flags = Arrow::BooleanArray.from_nullable(Array(Bool?).new(300) { |i| i % 5 == 0 ? nil : i % 3 == 0 }, pool: pool)
    texts = Arrow::Utf8ViewArray.from_nullable(Array(String?).new(300) { |i| i % 7 == 0 ? nil : "a value of some length #{i % 90}" }, pool: pool)
    columns = [numbers, floats, decimals, flags, texts] of Arrow::ColumnArray
    Arrow::RecordBatch.new(Arrow::Schema.new(columns.map_with_index { |column, i| Arrow::Field.new("c#{i}", column.data_type) }), columns)
  end

  @[NoInline]
  def self.rows(pool : Arrow::MemoryPool) : Arrow::SelectionVector
    Arrow::SelectionVector.from_indices(Array(UInt32).new(100) { |i| (i * 2).to_u32 }, pool: pool)
  end

  @[NoInline]
  def self.statistics(pool : Arrow::MemoryPool, column : Int32) : String
    all = Arrow::Stats::Collector.collect_column(batch(pool).columns[column])
    selected = Arrow::Stats::Collector.collect_column(batch(pool).columns[column], rows(pool))
    [all, selected].map { |stats| {stats.min, stats.max, stats.null_count} }.inspect
  end

  @[NoInline]
  def self.filter(pool : Arrow::MemoryPool, column : Int32) : Bytes
    filter = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(500_i64)
    filter.insert_column(batch(pool).columns[column])
    filter.insert_column(batch(pool).columns[column], rows(pool))
    filter.to_bytes
  end
end

describe "Arrow::Stats with temporary arrays" do
  5.times do |column|
    it "describes column #{column}" do
      pool = Arrow::MemoryPool.new
      statistics, filter = Temporary.statistics(pool, column), Temporary.filter(pool, column)
      Arrow::EagerGC.run do
        Temporary.statistics(pool, column).should eq(statistics)
        Temporary.filter(pool, column).should eq(filter)
      end
    end
  end
end
