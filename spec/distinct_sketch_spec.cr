require "./spec_helper"

private alias Sketch = Arrow::Stats::DistinctSketch

private def sketch_of(values : Enumerable, precision : Int32 = 12) : Sketch
  Sketch.new(precision).tap { |sketch| values.each { |value| sketch.insert(value) } }
end

private def sketch_column(column : Arrow::ColumnArray, selection : Arrow::SelectionVector? = nil) : Sketch
  Sketch.new.tap(&.insert_column(column, selection))
end

describe Arrow::Stats::DistinctSketch do
  it "estimates within the stated error from no values to many" do
    Sketch.new.distinct_count.should eq(0)
    {4, 8, 10}.each do |precision|
      {1, 2, 10, 100, 700, 3000, 10_000}.each do |count|
        trials = 25
        squares = 0.0
        sum = 0.0
        trials.times do |trial|
          sketch = Sketch.new(precision)
          count.times { |i| sketch.insert(7919_i64 * (trial * 1_000_000 + i)) }
          error = sketch.estimate / count - 1
          squares += error * error
          sum += error
        end
        limit = Sketch.new(precision).relative_error
        # The root mean square of 25 errors stays below 1.6 times the standard error,
        # and their mean below 0.8 times it, in all but one of about 10,000 cases.
        Math.sqrt(squares / trials).should be < limit * 1.6
        (sum / trials).abs.should be < limit * 0.8
      end
    end
  end

  it "counts repeated values once" do
    sketch = sketch_of((0...2000).map { |i| i % 50 })
    sketch.distinct_count.should be_close(50, 2)
    sketch.should eq(sketch_of(0...50))
  end

  it "takes equal values as one whatever their type" do
    sketch_of([5_i8, 5_u8, 5_i16, 5, 5_u32, 5_i64, 5_u64, 5_i128]).should eq(sketch_of([5]))
    sketch_of([0.0, -0.0, 0.0_f32]).should eq(sketch_of([0.0]))
    sketch_of([Float64::NAN, -Float64::NAN, Float32::NAN]).should eq(sketch_of([Float64::NAN]))
    sketch_of(["ab", "ab".to_slice]).should eq(sketch_of(["ab"]))
    sketch_of([Int128::MAX, Int128::MIN, 1_i128 << 64, 0_i128]).distinct_count.should eq(4)
  end

  it "merges into the sketch of all values, also across precisions" do
    evens = (0...20_000).step(2).to_a
    threes = (0...30_000).step(3).to_a
    all = evens + threes
    sketch_of(evens).merge(sketch_of(threes)).should eq(sketch_of(all))
    sketch_of(evens, 14).merge(sketch_of(threes, 9)).should eq(sketch_of(all, 9))
    sketch_of(evens, 9).merge(sketch_of(threes, 14)).should eq(sketch_of(all, 9))
    sketch_of(evens, 5).merge!(sketch_of(threes, 18)).should eq(sketch_of(all, 5))
    expect_raises(ArgumentError) { Sketch.new(10).merge!(Sketch.new(9)) }

    original = sketch_of(evens)
    copy = original.dup
    copy.should eq(original)
    copy.clear
    copy.empty?.should be_true
    original.should eq(sketch_of(evens))
  end

  it "is stored in a fixed format and rejects anything else" do
    sketch = sketch_of(0...1000, 10)
    bytes = sketch.to_bytes
    bytes.size.should eq(5 + 1024)
    # Stored sketches have to stay readable and mergeable.
    Arrow::Stats::Hasher.xxh64_bytes(bytes.to_unsafe, bytes.size).should eq(1477209170931388551_u64)
    Sketch.from_bytes(bytes).should eq(sketch)

    expect_raises(Arrow::Error) { Sketch.from_bytes(Bytes.empty) }
    expect_raises(Arrow::Error) { Sketch.from_bytes("AHL1".to_slice) }
    expect_raises(Arrow::Error) { Sketch.from_bytes(bytes[0, 1000]) }
    expect_raises(Arrow::Error) { Sketch.from_bytes(bytes.dup.tap(&.[]=(0, 0_u8))) }
    expect_raises(Arrow::Error) { Sketch.from_bytes(bytes.dup.tap(&.[]=(4, 11_u8))) }
    expect_raises(Arrow::Error) { Sketch.from_bytes(bytes.dup.tap(&.[]=(4, 200_u8))) }
    expect_raises(Arrow::Error, /range/) { Sketch.from_bytes(bytes.dup.tap(&.[]=(9, 56_u8))) }
    expect_raises(ArgumentError) { Sketch.new(3) }
    expect_raises(ArgumentError) { Sketch.new(19) }
  end

  it "counts the values of every column type" do
    with_checked_pool do |pool|
      ints = Arrow::Int32Array.from_nullable([1, nil, 2, 1, 3], pool: pool)
      sketch_column(ints).should eq(sketch_of([1, 2, 3]))
      selection = Arrow::SelectionVector.from_indices([0_u32, 1_u32, 3_u32], pool: pool)
      sketch_column(ints, selection).should eq(sketch_of([1]))

      floats = Arrow::Float64Array.from_values([0.0, -0.0, Float64::NAN, 1.5], pool: pool)
      sketch_column(floats).should eq(sketch_of([0.0, Float64::NAN, 1.5]))
      bools = Arrow::BooleanArray.from_nullable([true, nil, false, true], pool: pool)
      sketch_column(bools).should eq(sketch_of([true, false]))
      strings = Arrow::Utf8ViewArray.from_nullable(["a", nil, "a value longer than twelve", "a"], pool: pool)
      sketch_column(strings).should eq(sketch_of(["a", "a value longer than twelve"]))
      decimals = Arrow::Decimal128Array.from_nullable([10_i128 ** 30, nil, 5_i128], 38, 2, pool: pool)
      sketch_column(decimals).should eq(sketch_of([10_i128 ** 30, 5_i128]))

      # An unused entry, a null entry and a duplicate one.
      entries = Arrow::Utf8ViewArray.from_nullable(["a", "unused", nil, "a", "b"], pool: pool)
      dictionary = Arrow::DictionaryArray.new(Arrow::Int32Array.from_nullable([0, 2, nil, 3, 4], pool: pool), entries)
      sketch_column(dictionary).should eq(sketch_of(["a", "b"]))
      constant = Arrow::ConstantArray.new(Arrow::Int64Array.from_values([7_i64], pool: pool), 100)
      sketch_column(constant).should eq(sketch_of([7]))
      sketch_column(Arrow::NullColumnArray.new(3)).empty?.should be_true
      empty = ints.slice(0, 0)
      sketch_column(empty).empty?.should be_true

      lists = Arrow::ListArray.from_int64_lists([[1_i64, 2_i64], [1_i64], [] of Int64, [1_i64, 2_i64], [2_i64, 1_i64]], pool: pool)
      sketch_column(lists).distinct_count.should eq(4)
      tail = lists.slice(3, 2)
      sketch_column(tail).distinct_count.should eq(2)
      structs = Arrow::StructArray.new(["x", "y"], [ints.retain, Arrow::Int32Array.from_values([1, 1, 1, 1, 1], pool: pool)] of Arrow::ColumnArray, 5)
      sketch_column(structs).distinct_count.should eq(4) # A null field is a value of its own.

      [ints, selection, floats, bools, strings, decimals, dictionary, constant, empty, lists, tail, structs].each(&.release)
    end
  end

  it "fills in the distinct counts of a table on request" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("x", Arrow::DataType.int64)])
      batches = Array.new(3) do |b|
        Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values(Array.new(100) { |i| (b * 50 + i).to_i64 }, pool: pool)] of Arrow::ColumnArray)
      end
      stats = Arrow::Stats::Collector.collect(schema, batches, distinct_counts: true)
      stats["x"].distinct_count.not_nil!.should be_close(200, 6)
      stats["x"].max.should eq(199)
      stats["x"].null_count_known?.should be_true
      Arrow::Stats::Collector.collect(schema, batches)["x"].distinct_count.should be_nil
      batches.each(&.release)
    end
  end
end
