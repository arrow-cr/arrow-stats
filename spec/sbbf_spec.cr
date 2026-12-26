require "./spec_helper"

describe Arrow::Stats::Hasher do
  it "matches official XXH64 (seed = 0) test vectors across scalars and bytes" do
    # Official XXH64("", seed = 0) = 0xef46db3751d8e999
    Arrow::Stats::Hasher.hash_string("").should eq(0xef46db3751d8e999_u64)

    # Scalar fast paths must match raw little-endian byte hashing identically
    u32_val = 0x12345678_u32
    u32_bytes = Bytes[0x78_u8, 0x56_u8, 0x34_u8, 0x12_u8]
    Arrow::Stats::Hasher.hash_u32(u32_val).should eq(Arrow::Stats::Hasher.hash_slice(u32_bytes))
    Arrow::Stats::Hasher.hash_i32(u32_val.to_i32!).should eq(Arrow::Stats::Hasher.hash_u32(u32_val))

    u64_val = 0x0102030405060708_u64
    u64_bytes = Bytes[0x08_u8, 0x07_u8, 0x06_u8, 0x05_u8, 0x04_u8, 0x03_u8, 0x02_u8, 0x01_u8]
    Arrow::Stats::Hasher.hash_u64(u64_val).should eq(Arrow::Stats::Hasher.hash_slice(u64_bytes))
    Arrow::Stats::Hasher.hash_i64(u64_val.to_i64!).should eq(Arrow::Stats::Hasher.hash_u64(u64_val))

    # Multi-stripe (>= 32 bytes) hashing
    long_str = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ!!"
    Arrow::Stats::Hasher.hash_string(long_str).should eq(Arrow::Stats::Hasher.hash_slice(long_str.to_slice))
    Arrow::Stats::Hasher.hash_value(long_str).should eq(Arrow::Stats::Hasher.hash_string(long_str))
    Arrow::Stats::Hasher.hash_value(true).should eq(Arrow::Stats::Hasher.hash_u32(1_u32))
    Arrow::Stats::Hasher.hash_value(false).should eq(Arrow::Stats::Hasher.hash_u32(0_u32))
    Arrow::Stats::Hasher.hash_value(3.25_f64).should eq(Arrow::Stats::Hasher.hash_f64(3.25_f64))
    Arrow::Stats::Hasher.hash_value(1.5_f32).should eq(Arrow::Stats::Hasher.hash_f32(1.5_f32))
  end

  it "hashes Arrow columns without leaks and reports supported types" do
    Arrow::Stats::Hasher.supported_type?(Arrow::DataType.int64).should be_true
    Arrow::Stats::Hasher.supported_type?(Arrow::DataType.utf8_view).should be_true
    Arrow::Stats::Hasher.supported_type?(Arrow::DataType.date32).should be_true
    Arrow::Stats::Hasher.supported_type?(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)).should be_true
    Arrow::Stats::Hasher.supported_type?(Arrow::DataType.null).should be_false

    with_checked_pool do |pool|
      i64 = Arrow::Int64Array.from_nullable([100_i64, nil], pool: pool)
      str = Arrow::Utf8ViewArray.from_nullable(["hello_world_long_string", nil], pool: pool)
      bin = Arrow::BinaryViewArray.from_nullable([Bytes[1, 2, 3], nil], pool: pool)
      bool = Arrow::BooleanArray.from_values([true, false], pool: pool)
      const_col = Arrow::ConstantArray.new(Arrow::Int32Array.from_values([42], pool: pool), 2)

      begin
        Arrow::Stats::Hasher.hash_column_row(i64, 0).should eq(Arrow::Stats::Hasher.hash_i64(100_i64))
        Arrow::Stats::Hasher.hash_column_row(i64, 1).should be_nil
        Arrow::Stats::Hasher.hash_column_row(str, 0).should eq(Arrow::Stats::Hasher.hash_string("hello_world_long_string"))
        Arrow::Stats::Hasher.hash_column_row(str, 1).should be_nil
        Arrow::Stats::Hasher.hash_column_row(bin, 0).should eq(Arrow::Stats::Hasher.hash_slice(Bytes[1, 2, 3]))
        Arrow::Stats::Hasher.hash_column_row(bool, 0).should eq(Arrow::Stats::Hasher.hash_u32(1_u32))
        Arrow::Stats::Hasher.hash_column_row(const_col, 1).should eq(Arrow::Stats::Hasher.hash_i32(42))
      ensure
        i64.release
        str.release
        bin.release
        bool.release
        const_col.release
      end
    end
  end
end

describe Arrow::Stats::SplitBlockBloomFilter do
  it "validates sizing, guarantees 64-byte alignment, and round-trips via to_bytes/from_bytes" do
    Arrow::Stats::SplitBlockBloomFilter.optimal_num_bytes(0_i64).should eq(32)
    Arrow::Stats::SplitBlockBloomFilter.optimal_num_bytes(1_000_i64, 0.01).should be >= 1024

    expect_raises(ArgumentError) { Arrow::Stats::SplitBlockBloomFilter.optimal_num_bytes(100_i64, 0.0) }
    expect_raises(ArgumentError) { Arrow::Stats::SplitBlockBloomFilter.optimal_num_bytes(100_i64, 1.0) }
    expect_raises(ArgumentError) { Arrow::Stats::SplitBlockBloomFilter.new(16) }
    expect_raises(ArgumentError) { Arrow::Stats::SplitBlockBloomFilter.new(48) }
    expect_raises(Arrow::Error) { Arrow::Stats::SplitBlockBloomFilter.from_bytes(Bytes.new(12)) }

    bf = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(1_000_i64, 0.01)
    (bf.blocks_ptr.address % 64_u64).should eq(0_u64)

    (0_i64...500_i64).each { |v| bf.insert(v) }
    bf.insert("alpha")
    bf.insert(Bytes[0xDE, 0xAD, 0xBE, 0xEF])
    bf.insert(3.14_f64)

    (0_i64...500_i64).each do |v|
      bf.might_contain?(v).should be_true
      bf.check_value(v).should be_true
      bf.check_hash(Arrow::Stats::Hasher.hash_i64(v)).should be_true
    end
    bf.check_value("alpha").should be_true
    bf.check_value(Bytes[0xDE, 0xAD, 0xBE, 0xEF]).should be_true
    bf.check_value(3.14_f64).should be_true

    # Round-trip raw bytes
    raw = bf.to_bytes
    raw.size.should eq(bf.num_bytes)
    restored = Arrow::Stats::SplitBlockBloomFilter.from_bytes(raw)
    restored.num_bytes.should eq(bf.num_bytes)
    restored.set_bit_count.should eq(bf.set_bit_count)
    restored.check_value(42_i64).should be_true
    restored.check_value("alpha").should be_true

    # Empirical FPP sanity check on disjoint keys
    false_positives = 0
    (100_000_i64...101_000_i64).each do |v|
      false_positives += 1 if restored.check_value(v)
    end
    false_positives.should be < 50
  end

  it "merges equal-sized filters and rejects mismatched sizes" do
    bf1 = Arrow::Stats::SplitBlockBloomFilter.new(256)
    bf2 = Arrow::Stats::SplitBlockBloomFilter.new(256)
    bf1.insert(10_i64)
    bf2.insert(20_i64)

    bf1.merge!(bf2)
    bf1.check_value(10_i64).should be_true
    bf1.check_value(20_i64).should be_true
    bf1.fill_ratio.should be > 0.0

    other = Arrow::Stats::SplitBlockBloomFilter.new(512)
    expect_raises(ArgumentError) { bf1.merge!(other) }
  end

  it "inserts and filters Arrow columns (single and composite) with zero MemoryPool leaks" do
    with_checked_pool do |pool|
      build_i64 = Arrow::Int64Array.from_nullable([10_i64, nil, 30_i64, 50_i64, 70_i64], pool: pool)
      probe_i64 = Arrow::Int64Array.from_nullable([10_i64, 20_i64, 30_i64, nil, 50_i64, 999_i64], pool: pool)
      build_str = Arrow::Utf8ViewArray.from_values(["red", "green_long_string", "blue", "yellow", "purple"], pool: pool)
      probe_str = Arrow::Utf8ViewArray.from_values(["red", "orange", "green_long_string", "cyan"], pool: pool)

      begin
        bf_i64 = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(100_i64, 0.001)
        bf_i64.insert_column(build_i64).should eq(4_i64)

        sel = bf_i64.filter_column(probe_i64, pool: pool)
        begin
          matched = sel.to_a
          matched.should contain(0_u32)
          matched.should contain(2_u32)
          matched.should contain(4_u32)
          matched.should_not contain(3_u32) # null must never match
        ensure
          sel.release
        end

        bf_str = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(100_i64, 0.001)
        bf_str.insert_column(build_str).should eq(5_i64)
        sel_str = bf_str.probe_column(probe_str, pool: pool)
        begin
          matched_s = sel_str.to_a
          matched_s.should contain(0_u32)
          matched_s.should contain(2_u32)
        ensure
          sel_str.release
        end

        # Composite multi-column insert & filter
        bf_comp = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(100_i64, 0.001)
        bf_comp.insert_columns([build_i64, build_str] of Arrow::ColumnArray).should eq(4_i64)
        sel_comp = bf_comp.filter_columns([build_i64, build_str] of Arrow::ColumnArray, pool: pool)
        begin
          sel_comp.to_a.should eq([0_u32, 2_u32, 3_u32, 4_u32])
        ensure
          sel_comp.release
        end
      ensure
        build_i64.release
        probe_i64.release
        build_str.release
        probe_str.release
      end
    end
  end
end

describe Arrow::Stats::BloomFilterCache do
  it "caches filters (including nil entries) thread-safely and tracks hits/misses" do
    cache = Arrow::Stats::BloomFilterCache.new
    bf = Arrow::Stats::SplitBlockBloomFilter.new(64)
    bf.insert(42_i64)

    loads = Atomic(Int32).new(0)
    got1 = cache.fetch("part-0.parquet", 0, 1) do
      loads.add(1)
      bf
    end
    got1.should_not be_nil
    got1.not_nil!.check_value(42_i64).should be_true
    cache.misses.should eq(1_i64)
    cache.hits.should eq(0_i64)
    cache.size.should eq(1)

    # Hit on same key does not invoke loader
    got2 = cache.fetch("part-0.parquet", 0, 1) do
      loads.add(1)
      nil
    end
    got2.should_not be_nil
    loads.get.should eq(1)
    cache.hits.should eq(1_i64)

    # Negative caching of nil filter
    nil_loads = 0
    cache.fetch("part-0.parquet", 0, 2) do
      nil_loads += 1
      nil
    end.should be_nil
    cache.fetch("part-0.parquet", 0, 2) do
      nil_loads += 1
      bf
    end.should be_nil
    nil_loads.should eq(1)
    cache.size.should eq(2)

    # Concurrent reader safety
    done = Channel(Nil).new(8)
    8.times do
      spawn do
        50.times do
          res = cache.fetch("part-0.parquet", 0, 1) { bf }
          res.should_not be_nil
        end
        done.send(nil)
      end
    end
    8.times { done.receive }

    cache.hits.should eq(402_i64)
    cache.clear
    cache.size.should eq(0)
  end

  it "drops the filters that were used least recently" do
    cache = Arrow::Stats::BloomFilterCache.new(max_bytes: 3_000_i64)
    load = ->(name : String) { cache.fetch(name, 0, 0) { Arrow::Stats::SplitBlockBloomFilter.new(1024) } }
    load.call("a")
    load.call("b")
    load.call("a")
    cache.bytes.should be > 2048
    load.call("c")
    cache.size.should eq(2)
    cache.bytes.should be <= 3_000
    {"a" => true, "c" => true, "b" => false}.each do |name, kept|
      loaded = false
      cache.fetch(name, 0, 0) { loaded = true; nil }
      loaded.should eq(!kept)
    end
    100.times { |i| cache.fetch("missing #{i}", 0, 0) { nil } }
    cache.bytes.should be <= 3_000
    cache.fetch("large", 0, 0) { Arrow::Stats::SplitBlockBloomFilter.new(4096) }.not_nil!.num_bytes.should eq(4096)
    cache.bytes.should be <= 3_000
    cache.clear
    {cache.size, cache.bytes}.should eq({0, 0})
  end
end
