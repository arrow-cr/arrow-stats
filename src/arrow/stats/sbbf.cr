require "sync"
require "arrow-array"
require "arrow-predicate"

module Arrow
  module Stats
    # Official Apache Parquet SBBF XXH64 (seed = 0) zero-allocation hasher.
    #
    # Matches `parquet::bloom_filter::Sbbf` (`twox_hash::XxHash64::oneshot(0, bytes)`):
    # - `Int64` / `UInt64` -> 8 little-endian bytes (`xxh64_u64`)
    # - `Int32` / `UInt32` -> 4 little-endian bytes (`xxh64_u32`)
    # - `Float64` -> `unsafe_as(UInt64)` 8 little-endian bytes (`xxh64_u64`)
    # - `Float32` -> `unsafe_as(UInt32)` 4 little-endian bytes (`xxh64_u32`)
    # - `String` / `Bytes` -> raw UTF-8 / byte slice (`xxh64_bytes`)
    #
    # ```
    # h1 = Arrow::Stats::Hasher.hash_i64(42_i64)
    # h2 = Arrow::Stats::Hasher.hash_string("arrow")
    # combined = Arrow::Stats::Hasher.combine(h1, h2)
    # ```
    module Hasher
      extend self

      # XXH64 mixing prime 1 (`11400714785074694791`).
      PRIME64_1 = 0x9E3779B185EBCA87_u64
      # XXH64 mixing prime 2 (`14029467366897019727`).
      PRIME64_2 = 0xC2B2AE3D27D4EB4F_u64
      # XXH64 mixing prime 3 (`1609587929392839161`).
      PRIME64_3 = 0x165667B19E3779F9_u64
      # XXH64 mixing prime 4 (`9650029242287828579`).
      PRIME64_4 = 0x85EBCA77C2B2AE63_u64
      # XXH64 mixing prime 5 (`2870177450012600261`).
      PRIME64_5 = 0x27D4EB2F165667C5_u64

      @[AlwaysInline]
      private def rotl64(x : UInt64, r : Int32) : UInt64
        x.unsafe_shl(r) | x.unsafe_shr(64 &- r)
      end

      @[AlwaysInline]
      private def xxh64_round(acc : UInt64, input : UInt64) : UInt64
        acc &+= input &* PRIME64_2
        acc = rotl64(acc, 31)
        acc &* PRIME64_1
      end

      @[AlwaysInline]
      private def xxh64_merge_round(acc : UInt64, val : UInt64) : UInt64
        v = xxh64_round(0_u64, val)
        acc ^= v
        acc &* PRIME64_1 &+ PRIME64_4
      end

      @[AlwaysInline]
      private def xxh64_avalanche(h : UInt64) : UInt64
        h ^= h.unsafe_shr(33)
        h &*= PRIME64_2
        h ^= h.unsafe_shr(29)
        h &*= PRIME64_3
        h ^ h.unsafe_shr(32)
      end

      # Spec-exact zero-branch XXH64 (seed = 0) for 8 little-endian bytes.
      @[AlwaysInline]
      def xxh64_u64(v : UInt64) : UInt64
        h = (PRIME64_5 &+ 8_u64) ^ (rotl64(v &* PRIME64_2, 31) &* PRIME64_1)
        h = rotl64(h, 27) &* PRIME64_1 &+ PRIME64_4
        xxh64_avalanche(h)
      end

      # Spec-exact zero-branch XXH64 (seed = 0) for 4 little-endian bytes.
      @[AlwaysInline]
      def xxh64_u32(v : UInt32) : UInt64
        h = (PRIME64_5 &+ 4_u64) ^ (v.to_u64 &* PRIME64_1)
        h = rotl64(h, 23) &* PRIME64_2 &+ PRIME64_3
        xxh64_avalanche(h)
      end

      # Computes the Parquet SBBF XXH64 hash of an unsigned 64-bit integer.
      @[AlwaysInline]
      def hash_u64(v : UInt64) : UInt64
        xxh64_u64(v)
      end

      # Computes the Parquet SBBF XXH64 hash of a signed 64-bit integer.
      @[AlwaysInline]
      def hash_i64(v : Int64) : UInt64
        xxh64_u64(v.to_u64!)
      end

      # Computes the Parquet SBBF XXH64 hash of an unsigned 32-bit integer.
      @[AlwaysInline]
      def hash_u32(v : UInt32) : UInt64
        xxh64_u32(v)
      end

      # Computes the Parquet SBBF XXH64 hash of a signed 32-bit integer.
      @[AlwaysInline]
      def hash_i32(v : Int32) : UInt64
        xxh64_u32(v.to_u32!)
      end

      # Computes the Parquet SBBF XXH64 hash of a `Float64` bit pattern.
      @[AlwaysInline]
      def hash_f64(v : Float64) : UInt64
        xxh64_u64(v.unsafe_as(UInt64))
      end

      # Computes the Parquet SBBF XXH64 hash of a `Float32` bit pattern.
      @[AlwaysInline]
      def hash_f32(v : Float32) : UInt64
        xxh64_u32(v.unsafe_as(UInt32))
      end

      # Mixes two 64-bit hashes `h1` and `h2` into a composite 64-bit hash.
      @[AlwaysInline]
      def combine(h1 : UInt64, h2 : UInt64) : UInt64
        h = h1 ^ (rotl64(h2 &* PRIME64_2, 31) &* PRIME64_1)
        h = rotl64(h, 27) &* PRIME64_1 &+ PRIME64_4
        xxh64_avalanche(h)
      end

      @[AlwaysInline]
      private def read_u32_le(ptr : Pointer(UInt8)) : UInt32
        {% if flag?(:big_endian) %}
          ptr[0].to_u32 | (ptr[1].to_u32 << 8) | (ptr[2].to_u32 << 16) | (ptr[3].to_u32 << 24)
        {% else %}
          val = 0_u32
          Intrinsics.memcpy(pointerof(val).as(Void*), ptr.as(Void*), 4_u64, false)
          val
        {% end %}
      end

      @[AlwaysInline]
      private def read_u64_le(ptr : Pointer(UInt8)) : UInt64
        {% if flag?(:big_endian) %}
          read_u32_le(ptr).to_u64 | (read_u32_le(ptr + 4).to_u64 << 32)
        {% else %}
          val = 0_u64
          Intrinsics.memcpy(pointerof(val).as(Void*), ptr.as(Void*), 8_u64, false)
          val
        {% end %}
      end

      # Spec-exact Apache Parquet XXH64 (seed = 0) over raw byte pointers.
      def xxh64_bytes(ptr : Pointer(UInt8), len : Int32) : UInt64
        p = ptr
        end_ptr = ptr + len

        if len >= 32
          limit = end_ptr - 32
          v1 = PRIME64_1 &+ PRIME64_2
          v2 = PRIME64_2
          v3 = 0_u64
          v4 = 0_u64 &- PRIME64_1

          while p <= limit
            v1 = xxh64_round(v1, read_u64_le(p))
            v2 = xxh64_round(v2, read_u64_le(p + 8))
            v3 = xxh64_round(v3, read_u64_le(p + 16))
            v4 = xxh64_round(v4, read_u64_le(p + 24))
            p += 32
          end

          h64 = rotl64(v1, 1) &+ rotl64(v2, 7) &+ rotl64(v3, 12) &+ rotl64(v4, 18)
          h64 = xxh64_merge_round(h64, v1)
          h64 = xxh64_merge_round(h64, v2)
          h64 = xxh64_merge_round(h64, v3)
          h64 = xxh64_merge_round(h64, v4)
        else
          h64 = PRIME64_5
        end

        h64 &+= len.to_u64

        while p + 8 <= end_ptr
          k1 = xxh64_round(0_u64, read_u64_le(p))
          h64 ^= k1
          h64 = rotl64(h64, 27) &* PRIME64_1 &+ PRIME64_4
          p += 8
        end

        if p + 4 <= end_ptr
          h64 ^= read_u32_le(p).to_u64 &* PRIME64_1
          h64 = rotl64(h64, 23) &* PRIME64_2 &+ PRIME64_3
          p += 4
        end

        while p < end_ptr
          h64 ^= p.value.to_u64 &* PRIME64_5
          h64 = rotl64(h64, 11) &* PRIME64_1
          p += 1
        end

        xxh64_avalanche(h64)
      end

      # Computes the XXH64 hash over `len` raw bytes starting at `ptr`.
      @[AlwaysInline]
      def hash_bytes(ptr : Pointer(UInt8), len : Int32) : UInt64
        xxh64_bytes(ptr, len)
      end

      # Computes the XXH64 hash of the UTF-8 bytes of `s`.
      @[AlwaysInline]
      def hash_string(s : String) : UInt64
        xxh64_bytes(s.to_unsafe, s.bytesize)
      end

      # Computes the XXH64 hash of the byte slice `b`.
      @[AlwaysInline]
      def hash_slice(b : Bytes) : UInt64
        xxh64_bytes(b.to_unsafe, b.size)
      end

      # Hashes an `Int64` value using Parquet SBBF XXH64.
      @[AlwaysInline]
      def hash_value(v : Int64) : UInt64
        hash_i64(v)
      end

      # Hashes an `Int32` value using Parquet SBBF XXH64.
      @[AlwaysInline]
      def hash_value(v : Int32) : UInt64
        hash_i32(v)
      end

      # Hashes an `Int16` value widened to `Int32`.
      @[AlwaysInline]
      def hash_value(v : Int16) : UInt64
        hash_i32(v.to_i32)
      end

      # Hashes an `Int8` value widened to `Int32`.
      @[AlwaysInline]
      def hash_value(v : Int8) : UInt64
        hash_i32(v.to_i32)
      end

      # Hashes a `UInt64` value using Parquet SBBF XXH64.
      @[AlwaysInline]
      def hash_value(v : UInt64) : UInt64
        hash_u64(v)
      end

      # Hashes a `UInt32` value using Parquet SBBF XXH64.
      @[AlwaysInline]
      def hash_value(v : UInt32) : UInt64
        hash_u32(v)
      end

      # Hashes a `UInt16` value widened to `UInt32`.
      @[AlwaysInline]
      def hash_value(v : UInt16) : UInt64
        hash_u32(v.to_u32)
      end

      # Hashes a `UInt8` value widened to `UInt32`.
      @[AlwaysInline]
      def hash_value(v : UInt8) : UInt64
        hash_u32(v.to_u32)
      end

      # Hashes a `Float64` value using its IEEE-754 bit pattern.
      @[AlwaysInline]
      def hash_value(v : Float64) : UInt64
        hash_f64(v)
      end

      # Hashes a `Float32` value using its IEEE-754 bit pattern.
      @[AlwaysInline]
      def hash_value(v : Float32) : UInt64
        hash_f32(v)
      end

      # Hashes a `String` value using its UTF-8 bytes.
      @[AlwaysInline]
      def hash_value(v : String) : UInt64
        hash_string(v)
      end

      # Hashes a `Bytes` slice.
      @[AlwaysInline]
      def hash_value(v : Bytes) : UInt64
        hash_slice(v)
      end

      # Hashes a `Bool` value (`1_u32` for `true`, `0_u32` for `false`).
      @[AlwaysInline]
      def hash_value(v : Bool) : UInt64
        hash_u32(v ? 1_u32 : 0_u32)
      end

      # Hashes a single non-null cell of `col` at physical row `r` with zero String allocations.
      @[AlwaysInline]
      def hash_column_row(col : Arrow::ColumnArray, r : Int32) : UInt64?
        return nil if col.null?(r)
        case col
        when Arrow::Int64Array   then hash_i64(col.raw_value(r))
        when Arrow::Int32Array   then hash_i32(col.raw_value(r))
        when Arrow::Int16Array   then hash_i32(col.raw_value(r).to_i32)
        when Arrow::Int8Array    then hash_i32(col.raw_value(r).to_i32)
        when Arrow::UInt64Array  then hash_u64(col.raw_value(r))
        when Arrow::UInt32Array  then hash_u32(col.raw_value(r))
        when Arrow::UInt16Array  then hash_u32(col.raw_value(r).to_u32)
        when Arrow::UInt8Array   then hash_u32(col.raw_value(r).to_u32)
        when Arrow::Float64Array then hash_f64(col.raw_value(r))
        when Arrow::Float32Array then hash_f32(col.raw_value(r))
        when Arrow::Utf8ViewArray
          raw = col.raw_bytes(r)
          xxh64_bytes(raw.to_unsafe, raw.size)
        when Arrow::BinaryViewArray
          raw = col.raw_bytes(r)
          xxh64_bytes(raw.to_unsafe, raw.size)
        when Arrow::Float16Array         then hash_f16(col.raw_value(r))
        when Arrow::FixedSizeBinaryArray then hash_slice(col.raw_bytes(r))
        when Arrow::BooleanArray         then hash_u32(col.raw_value(r) ? 1_u32 : 0_u32)
        when Arrow::ConstantArray        then hash_column_row(col.value, 0)
        when Arrow::DictionaryArray      then hash_column_row(col.values, col.keys.raw_value(r).to_i32)
        when Arrow::RunEndEncodedArray   then hash_column_row(col.values, col.physical_index(r))
        else                                  nil
        end
      end

      # Whether row `row` stands for a null. `ColumnArray#null?` of a dictionary only tells
      # whether the key is one, and not whether it points at one.
      # :nodoc:
      def null_value?(col : Arrow::ColumnArray, row : Int32) : Bool
        return true if col.null?(row)
        case col
        when Arrow::DictionaryArray    then null_value?(col.values, col.keys.raw_value(row))
        when Arrow::RunEndEncodedArray then null_value?(col.values, col.physical_index(row))
        when Arrow::ConstantArray      then null_value?(col.value, 0)
        else                                false
        end
      end

      # Hashes a `Float16` value by its two little-endian bytes, as Parquet stores it.
      @[AlwaysInline]
      def hash_f16(v : Arrow::Float16) : UInt64
        bytes = StaticArray[v.bits.to_u8!, (v.bits >> 8).to_u8!]
        xxh64_bytes(bytes.to_unsafe, 2)
      end

      # Returns whether `SplitBlockBloomFilter#insert_column` hashes values of type `dt` as
      # the Parquet format does.
      #
      # `Decimal32`, `Decimal64` and `Date64` are hashed too, as the integers that Arrow
      # stores, but Parquet may store them otherwise. `Decimal128` and `Decimal256` are not
      # hashed at all, because Parquet's hash of them depends on the width chosen by the writer.
      def supported_type?(dt : Arrow::DataType) : Bool
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?,
             .uint8?, .uint16?, .uint32?, .uint64?,
             .float16?, .float32?, .float64?,
             .utf8_view?, .binary_view?, .fixed_size_binary?,
             .boolean?, .date32?, .time32?, .time64?, .timestamp?, .duration?
          true
        else
          false
        end
      end
    end

    # Putze/Sanders/Singler 256-bit (8 x UInt32) cache-line-aligned Split-Block
    # Bloom Filter (SBBF), matching the Apache Parquet & DataFusion specification.
    #
    # Value-type handle (`struct`) wrapping a 64-byte-aligned backing buffer so
    # `@blocks` and `@num_blocks_u64` remain in CPU registers across tight insert
    # and probe loops with zero heap-wrapper allocation and zero alias reloads.
    #
    # Each insert or probe touches a single 32-byte (256-bit) block aligned on a
    # 64-byte cache-line boundary, setting/checking 1 bit in each of its 8 UInt32
    # lanes using the standard Parquet 8-salt multiplicative hash mask.
    #
    # ```
    # sbbf = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(1_000_i64, fpp: 0.01)
    # sbbf.insert("order-42")
    # sbbf.might_contain?("order-42") # => true
    # sbbf.might_contain?("order-99") # => false
    # ```
    struct SplitBlockBloomFilter
      # Number of bytes in a single 256-bit SBBF block.
      BYTES_PER_BLOCK = 32
      # Number of 32-bit words in a single 256-bit SBBF block.
      WORDS_PER_BLOCK = 8
      # Minimum valid filter byte size (one 32-byte block).
      MIN_BYTES = 32
      # Maximum valid filter byte size (128 MiB per the Apache Parquet specification).
      MAX_BYTES = 128 * 1024 * 1024

      # Standard Apache Parquet 8-lane multiplicative hash salts.
      SALT = StaticArray[
        0x47b6137b_u32,
        0x44974d91_u32,
        0x8824ad5b_u32,
        0xa2b7289d_u32,
        0x705495c7_u32,
        0x2df1424b_u32,
        0x9efc4947_u32,
        0x5c6bfb31_u32,
      ]

      # Number of 256-bit blocks in this filter.
      getter num_blocks : Int32
      # Total byte size of the filter (`num_blocks * BYTES_PER_BLOCK`).
      getter num_bytes : Int32

      @num_blocks_u64 : UInt64
      @backing : Bytes
      @blocks : Pointer(UInt32)

      @[NoInline]
      private def self.raise_invalid_fpp(fpp : Float64) : NoReturn
        raise ArgumentError.new("fpp must be in (0.0, 1.0), got #{fpp}")
      end

      @[NoInline]
      protected def self.raise_invalid_num_bytes(num_bytes : Int32) : NoReturn
        raise ArgumentError.new(
          "num_bytes must be a multiple of #{BYTES_PER_BLOCK} (>= #{MIN_BYTES}), got #{num_bytes}"
        )
      end

      # Computes optimal power-of-two byte size for `ndv` distinct values and
      # target false-positive probability `fpp` using the Parquet SBBF formula.
      @[AlwaysInline]
      def self.optimal_num_bytes(ndv : Int64, fpp : Float64 = 0.01) : Int32
        return MIN_BYTES if ndv <= 0
        raise_invalid_fpp(fpp) unless fpp > 0.0 && fpp < 1.0

        # Parquet SBBF formula: m = -8 * ndv / ln(1 - fpp^(1/8)) bits
        # => bytes = -ndv / ln(1 - fpp^(1/8))
        denom = Math.log(1.0 - (fpp ** (1.0 / 8.0)))
        raw_bytes = Math.min((-ndv.to_f64 / denom).ceil, MAX_BYTES.to_f64).to_i64
        raw_bytes = MIN_BYTES.to_i64 if raw_bytes < MIN_BYTES.to_i64
        raw_bytes = MAX_BYTES.to_i64 if raw_bytes > MAX_BYTES.to_i64

        # O(1) round up to next power of 2 in [MIN_BYTES, MAX_BYTES]
        n = (raw_bytes &- 1_i64).to_u64
        pow2 = 1_u64.unsafe_shl(64 &- n.leading_zeros_count)
        pow2 = MAX_BYTES.to_u64 if pow2 > MAX_BYTES.to_u64
        pow2.to_i32
      end

      # Creates a SplitBlockBloomFilter sized for `ndv` expected distinct values
      # and target false-positive probability `fpp`.
      @[AlwaysInline]
      def self.for_expected_ndv(ndv : Int64, fpp : Float64 = 0.01) : SplitBlockBloomFilter
        new(optimal_num_bytes(ndv, fpp))
      end

      # Deserializes a Parquet-compatible SBBF byte buffer (raw little-endian 32-byte blocks).
      # Raises `Arrow::Error` if its size is not that of a filter.
      def self.from_bytes(bytes : Bytes) : SplitBlockBloomFilter
        if bytes.size < MIN_BYTES || (bytes.size % BYTES_PER_BLOCK) != 0
          raise Error.new(
            "Invalid SBBF byte length #{bytes.size}: must be a non-zero multiple of #{BYTES_PER_BLOCK}"
          )
        end
        bf = new(bytes.size)
        dst = bf.blocks_ptr
        words = bytes.size // 4
        {% if flag?(:big_endian) %}
          words.times do |i|
            off = i * 4
            dst[i] = bytes[off].to_u32 |
                     (bytes[off + 1].to_u32 << 8) |
                     (bytes[off + 2].to_u32 << 16) |
                     (bytes[off + 3].to_u32 << 24)
          end
        {% else %}
          Intrinsics.memcpy(dst.as(Void*), bytes.to_unsafe.as(Void*), bytes.size.to_u64, false)
        {% end %}
        bf
      end

      # Allocates a zero-initialized `SplitBlockBloomFilter` of `num_bytes`
      # (must be a non-zero multiple of `BYTES_PER_BLOCK`).
      @[AlwaysInline]
      def initialize(num_bytes : Int32)
        if num_bytes < MIN_BYTES || (num_bytes & (BYTES_PER_BLOCK - 1)) != 0
          SplitBlockBloomFilter.raise_invalid_num_bytes(num_bytes)
        end
        @num_bytes = num_bytes
        @num_blocks = num_bytes.unsafe_shr(5)
        @num_blocks_u64 = @num_blocks.to_u64
        # Allocate with 64-byte padding to guarantee 64-byte cache-line alignment.
        # `Bytes.new(size)` allocates zero-initialized memory via GC.malloc_atomic.
        @backing = Bytes.new(num_bytes &+ 64)
        base_addr = @backing.to_unsafe.address
        aligned_addr = (base_addr &+ 63_u64) & ~63_u64
        @blocks = Pointer(UInt32).new(aligned_addr)
      end

      # Returns the total number of bits in this filter (`num_bytes * 8`).
      def bit_size : Int64
        @num_bytes.to_i64 * 8_i64
      end

      # Returns a 64-byte-aligned raw pointer to the underlying `UInt32` block array.
      @[AlwaysInline]
      def blocks_ptr : Pointer(UInt32)
        @blocks
      end

      # Inserts a pre-computed 64-bit hash into the SBBF (zero allocations).
      # Uses the exact Parquet SBBF block-index formula `((h >> 32) * num_blocks) >> 32`
      # and keeps 8 contiguous `UInt32` lanes so LLVM SLP-vectorizes directly to NEON/AVX2.
      @[AlwaysInline]
      def insert_hash(h : UInt64) : Nil
        block_idx = (h.unsafe_shr(32) &* @num_blocks_u64).unsafe_shr(32)
        base = @blocks + block_idx.unsafe_shl(3)
        key = h.to_u32!

        base[0] |= 1_u32.unsafe_shl((key &* 0x47b6137b_u32).unsafe_shr(27))
        base[1] |= 1_u32.unsafe_shl((key &* 0x44974d91_u32).unsafe_shr(27))
        base[2] |= 1_u32.unsafe_shl((key &* 0x8824ad5b_u32).unsafe_shr(27))
        base[3] |= 1_u32.unsafe_shl((key &* 0xa2b7289d_u32).unsafe_shr(27))
        base[4] |= 1_u32.unsafe_shl((key &* 0x705495c7_u32).unsafe_shr(27))
        base[5] |= 1_u32.unsafe_shl((key &* 0x2df1424b_u32).unsafe_shr(27))
        base[6] |= 1_u32.unsafe_shl((key &* 0x9efc4947_u32).unsafe_shr(27))
        base[7] |= 1_u32.unsafe_shl((key &* 0x5c6bfb31_u32).unsafe_shr(27))
      end

      # Branchless SBBF probe over a single 256-bit block (zero allocations,
      # zero branch mispredictions, LLVM SLP-vectorizable across 8 x UInt32 lanes).
      # All 8 lane bits are set iff `(~base[i] & mask[i]) == 0` for every lane `i` in `0..7`.
      @[AlwaysInline]
      def might_contain_hash?(h : UInt64) : Bool
        block_idx = (h.unsafe_shr(32) &* @num_blocks_u64).unsafe_shr(32)
        base = @blocks + block_idx.unsafe_shl(3)
        key = h.to_u32!

        m0 = 1_u32.unsafe_shl((key &* 0x47b6137b_u32).unsafe_shr(27))
        m1 = 1_u32.unsafe_shl((key &* 0x44974d91_u32).unsafe_shr(27))
        m2 = 1_u32.unsafe_shl((key &* 0x8824ad5b_u32).unsafe_shr(27))
        m3 = 1_u32.unsafe_shl((key &* 0xa2b7289d_u32).unsafe_shr(27))
        m4 = 1_u32.unsafe_shl((key &* 0x705495c7_u32).unsafe_shr(27))
        m5 = 1_u32.unsafe_shl((key &* 0x2df1424b_u32).unsafe_shr(27))
        m6 = 1_u32.unsafe_shl((key &* 0x9efc4947_u32).unsafe_shr(27))
        m7 = 1_u32.unsafe_shl((key &* 0x5c6bfb31_u32).unsafe_shr(27))

        ((~base[0] & m0) |
          (~base[1] & m1) |
          (~base[2] & m2) |
          (~base[3] & m3) |
          (~base[4] & m4) |
          (~base[5] & m5) |
          (~base[6] & m6) |
          (~base[7] & m7)) == 0_u32
      end

      # Alias matching Rust `parquet::bloom_filter::Sbbf::check_hash`.
      @[AlwaysInline]
      def check_hash(h : UInt64) : Bool
        might_contain_hash?(h)
      end

      # Inserts a signed 64-bit integer directly without boxing.
      @[AlwaysInline]
      def insert_i64(value : Int64) : Nil
        insert_hash(Hasher.xxh64_u64(value.to_u64!))
      end

      # Inserts an unsigned 64-bit integer directly without boxing.
      @[AlwaysInline]
      def insert_u64(value : UInt64) : Nil
        insert_hash(Hasher.xxh64_u64(value))
      end

      # Inserts a signed 32-bit integer directly without boxing.
      @[AlwaysInline]
      def insert_i32(value : Int32) : Nil
        insert_hash(Hasher.xxh64_u32(value.to_u32!))
      end

      # Inserts an unsigned 32-bit integer directly without boxing.
      @[AlwaysInline]
      def insert_u32(value : UInt32) : Nil
        insert_hash(Hasher.xxh64_u32(value))
      end

      # Inserts a `Float64` directly without boxing.
      @[AlwaysInline]
      def insert_f64(value : Float64) : Nil
        insert_hash(Hasher.xxh64_u64(value.unsafe_as(UInt64)))
      end

      # Inserts a `Float32` directly without boxing.
      @[AlwaysInline]
      def insert_f32(value : Float32) : Nil
        insert_hash(Hasher.xxh64_u32(value.unsafe_as(UInt32)))
      end

      # Returns `true` if `value` (`Int64`) might be present in this filter.
      @[AlwaysInline]
      def might_contain_i64?(value : Int64) : Bool
        might_contain_hash?(Hasher.xxh64_u64(value.to_u64!))
      end

      # Returns `true` if `value` (`UInt64`) might be present in this filter.
      @[AlwaysInline]
      def might_contain_u64?(value : UInt64) : Bool
        might_contain_hash?(Hasher.xxh64_u64(value))
      end

      # Returns `true` if `value` (`Int32`) might be present in this filter.
      @[AlwaysInline]
      def might_contain_i32?(value : Int32) : Bool
        might_contain_hash?(Hasher.xxh64_u32(value.to_u32!))
      end

      # Returns `true` if `value` (`UInt32`) might be present in this filter.
      @[AlwaysInline]
      def might_contain_u32?(value : UInt32) : Bool
        might_contain_hash?(Hasher.xxh64_u32(value))
      end

      # Typed insert helpers
      @[AlwaysInline]
      def insert(value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | String | Bytes | Bool) : Nil
        insert_hash(Hasher.hash_value(value))
      end

      # Typed membership test helpers
      @[AlwaysInline]
      def might_contain?(value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | String | Bytes | Bool) : Bool
        might_contain_hash?(Hasher.hash_value(value))
      end

      # Membership test for floats. `0.0` and `-0.0` are equal but hash apart, so
      # both are probed. `NaN` has many bit patterns, so it is never ruled out.
      @[AlwaysInline]
      def might_contain?(value : Float64 | Float32) : Bool
        return true if value.nan? || might_contain_hash?(Hasher.hash_value(value))
        value == 0 && might_contain_hash?(Hasher.hash_value(-value))
      end

      # :ditto:
      def might_contain?(value : Arrow::Float16) : Bool
        return true if value.nan? || might_contain_hash?(Hasher.hash_f16(value))
        value == Arrow::Float16.zero && might_contain_hash?(Hasher.hash_f16(-value))
      end

      # Alias for `might_contain?`.
      @[AlwaysInline]
      def check_value(value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | String | Bytes | Bool) : Bool
        might_contain?(value)
      end

      # 4-way unrolled batch insertion of pre-computed 64-bit hashes.
      def insert_hashes(ptr : Pointer(UInt64), len : Int32) : Nil
        i = 0
        limit = len &- 3
        while i < limit
          h0 = ptr[i]
          h1 = ptr[i &+ 1]
          h2 = ptr[i &+ 2]
          h3 = ptr[i &+ 3]
          insert_hash(h0)
          insert_hash(h1)
          insert_hash(h2)
          insert_hash(h3)
          i &+= 4
        end
        while i < len
          insert_hash(ptr[i])
          i &+= 1
        end
      end

      # Batch-inserts all pre-computed 64-bit hashes from `hashes`.
      @[AlwaysInline]
      def insert_hashes(hashes : Slice(UInt64) | Array(UInt64)) : Nil
        insert_hashes(hashes.to_unsafe, hashes.size)
      end

      # 4-way unrolled batch insertion of `Int64` keys (overlaps 4 independent
      # XXH64 hash chains and hides L2/L3 cache miss latency on random blocks).
      def insert_int64_slice(ptr : Pointer(Int64), len : Int32) : Nil
        i = 0
        limit = len &- 3
        while i < limit
          h0 = Hasher.xxh64_u64(ptr[i].to_u64!)
          h1 = Hasher.xxh64_u64(ptr[i &+ 1].to_u64!)
          h2 = Hasher.xxh64_u64(ptr[i &+ 2].to_u64!)
          h3 = Hasher.xxh64_u64(ptr[i &+ 3].to_u64!)
          insert_hash(h0)
          insert_hash(h1)
          insert_hash(h2)
          insert_hash(h3)
          i &+= 4
        end
        while i < len
          insert_hash(Hasher.xxh64_u64(ptr[i].to_u64!))
          i &+= 1
        end
      end

      # Batch-inserts all `Int64` keys from `values`.
      @[AlwaysInline]
      def insert_int64_slice(values : Slice(Int64) | Array(Int64)) : Nil
        insert_int64_slice(values.to_unsafe, values.size)
      end

      # 4-way unrolled batch insertion of `UInt64` keys.
      def insert_uint64_slice(ptr : Pointer(UInt64), len : Int32) : Nil
        i = 0
        limit = len &- 3
        while i < limit
          h0 = Hasher.xxh64_u64(ptr[i])
          h1 = Hasher.xxh64_u64(ptr[i &+ 1])
          h2 = Hasher.xxh64_u64(ptr[i &+ 2])
          h3 = Hasher.xxh64_u64(ptr[i &+ 3])
          insert_hash(h0)
          insert_hash(h1)
          insert_hash(h2)
          insert_hash(h3)
          i &+= 4
        end
        while i < len
          insert_hash(Hasher.xxh64_u64(ptr[i]))
          i &+= 1
        end
      end

      # Batch-inserts all `UInt64` keys from `values`.
      @[AlwaysInline]
      def insert_uint64_slice(values : Slice(UInt64) | Array(UInt64)) : Nil
        insert_uint64_slice(values.to_unsafe, values.size)
      end

      # 4-way unrolled batch insertion of `Int32` keys.
      def insert_int32_slice(ptr : Pointer(Int32), len : Int32) : Nil
        i = 0
        limit = len &- 3
        while i < limit
          h0 = Hasher.xxh64_u32(ptr[i].to_u32!)
          h1 = Hasher.xxh64_u32(ptr[i &+ 1].to_u32!)
          h2 = Hasher.xxh64_u32(ptr[i &+ 2].to_u32!)
          h3 = Hasher.xxh64_u32(ptr[i &+ 3].to_u32!)
          insert_hash(h0)
          insert_hash(h1)
          insert_hash(h2)
          insert_hash(h3)
          i &+= 4
        end
        while i < len
          insert_hash(Hasher.xxh64_u32(ptr[i].to_u32!))
          i &+= 1
        end
      end

      # Batch-inserts all `Int32` keys from `values`.
      @[AlwaysInline]
      def insert_int32_slice(values : Slice(Int32) | Array(Int32)) : Nil
        insert_int32_slice(values.to_unsafe, values.size)
      end

      # 4-way unrolled batch insertion of `UInt32` keys.
      def insert_uint32_slice(ptr : Pointer(UInt32), len : Int32) : Nil
        i = 0
        limit = len &- 3
        while i < limit
          h0 = Hasher.xxh64_u32(ptr[i])
          h1 = Hasher.xxh64_u32(ptr[i &+ 1])
          h2 = Hasher.xxh64_u32(ptr[i &+ 2])
          h3 = Hasher.xxh64_u32(ptr[i &+ 3])
          insert_hash(h0)
          insert_hash(h1)
          insert_hash(h2)
          insert_hash(h3)
          i &+= 4
        end
        while i < len
          insert_hash(Hasher.xxh64_u32(ptr[i]))
          i &+= 1
        end
      end

      # Batch-inserts all `UInt32` keys from `values`.
      @[AlwaysInline]
      def insert_uint32_slice(values : Slice(UInt32) | Array(UInt32)) : Nil
        insert_uint32_slice(values.to_unsafe, values.size)
      end

      # Bitwise OR merge of another equal-sized SBBF into `self`.
      def merge!(other : SplitBlockBloomFilter) : self
        unless @num_blocks == other.num_blocks
          raise ArgumentError.new(
            "Cannot merge SBBFs of different sizes: #{@num_bytes} bytes vs #{other.num_bytes} bytes"
          )
        end
        qwords = @num_bytes.unsafe_shr(3)
        dst = @blocks.as(Pointer(UInt64))
        src = other.blocks_ptr.as(Pointer(UInt64))
        i = 0
        while i < qwords
          dst[i] |= src[i]
          dst[i &+ 1] |= src[i &+ 1]
          dst[i &+ 2] |= src[i &+ 2]
          dst[i &+ 3] |= src[i &+ 3]
          i &+= 4
        end
        self
      ensure
        Arrow.keep_alive(other)
      end

      # Serializes to Parquet SBBF-compatible little-endian raw bytes.
      def to_bytes : Bytes
        result = Bytes.new(@num_bytes)
        {% if flag?(:big_endian) %}
          words = @num_bytes // 4
          words.times do |i|
            w = @blocks[i]
            off = i * 4
            result[off] = (w & 0xff_u32).to_u8
            result[off + 1] = ((w >> 8) & 0xff_u32).to_u8
            result[off + 2] = ((w >> 16) & 0xff_u32).to_u8
            result[off + 3] = ((w >> 24) & 0xff_u32).to_u8
          end
        {% else %}
          Intrinsics.memcpy(result.to_unsafe.as(Void*), @blocks.as(Void*), @num_bytes.to_u64, false)
        {% end %}
        result
      end

      # Counts total set bits across all blocks using hardware popcount.
      def set_bit_count : Int64
        qwords = @num_bytes.unsafe_shr(3)
        ptr = @blocks.as(Pointer(UInt64))
        total = 0_i64
        i = 0
        while i < qwords
          total &+= ptr[i].popcount.to_i64 &+
                    ptr[i &+ 1].popcount.to_i64 &+
                    ptr[i &+ 2].popcount.to_i64 &+
                    ptr[i &+ 3].popcount.to_i64
          i &+= 4
        end
        total
      end

      # Returns the fraction of bits set (`set_bit_count / bit_size`) in `[0.0, 1.0]`.
      def fill_ratio : Float64
        set_bit_count.to_f64 / bit_size.to_f64
      end

      # Inserts all non-null values from a `ColumnArray` (respecting optional
      # `SelectionVector`). Zero `String` allocations on `Utf8ViewArray`.
      # Uses 4-way unrolled hashing + bit-setting on dense typed columns.
      # Returns the number of non-null rows inserted, which leaves out those of types that
      # cannot be hashed.
      #
      # Values are hashed as Arrow stores them. For a filter of a Parquet file, pass the
      # column in the form in which the file stores it. See `Hasher.supported_type?`.
      def insert_column(col : Arrow::ColumnArray, selection : Arrow::SelectionVector? = nil) : Int64
        inserted = 0_i64
        has_nulls = col.null_count > 0

        case col
        when Arrow::Int64Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            insert_int64_slice(ptr, len)
            return len.to_i64
          end
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_i64(ptr[r]))
            inserted += 1_i64
          end
        when Arrow::UInt64Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            insert_uint64_slice(ptr, len)
            return len.to_i64
          end
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_u64(ptr[r]))
            inserted += 1_i64
          end
        when Arrow::Int32Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            insert_int32_slice(ptr, len)
            return len.to_i64
          end
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_i32(ptr[r]))
            inserted += 1_i64
          end
        when Arrow::UInt32Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            insert_uint32_slice(ptr, len)
            return len.to_i64
          end
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_u32(ptr[r]))
            inserted += 1_i64
          end
        when Arrow::Float64Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            insert_uint64_slice(ptr.as(Pointer(UInt64)), len)
            return len.to_i64
          end
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_f64(ptr[r]))
            inserted += 1_i64
          end
        when Arrow::Float32Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            insert_uint32_slice(ptr.as(Pointer(UInt32)), len)
            return len.to_i64
          end
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_f32(ptr[r]))
            inserted += 1_i64
          end
        when Arrow::Utf8ViewArray
          if !has_nulls && selection.nil?
            len = col.length
            r = 0
            limit = len &- 3
            while r < limit
              b0 = col.raw_bytes(r)
              b1 = col.raw_bytes(r &+ 1)
              b2 = col.raw_bytes(r &+ 2)
              b3 = col.raw_bytes(r &+ 3)
              h0 = Hasher.xxh64_bytes(b0.to_unsafe, b0.size)
              h1 = Hasher.xxh64_bytes(b1.to_unsafe, b1.size)
              h2 = Hasher.xxh64_bytes(b2.to_unsafe, b2.size)
              h3 = Hasher.xxh64_bytes(b3.to_unsafe, b3.size)
              insert_hash(h0)
              insert_hash(h1)
              insert_hash(h2)
              insert_hash(h3)
              r &+= 4
            end
            while r < len
              raw = col.raw_bytes(r)
              insert_hash(Hasher.xxh64_bytes(raw.to_unsafe, raw.size))
              r &+= 1
            end
            return len.to_i64
          end
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            raw = col.raw_bytes(r)
            insert_hash(Hasher.xxh64_bytes(raw.to_unsafe, raw.size))
            inserted += 1_i64
          end
        when Arrow::BinaryViewArray
          if !has_nulls && selection.nil?
            len = col.length
            r = 0
            limit = len &- 3
            while r < limit
              b0 = col.raw_bytes(r)
              b1 = col.raw_bytes(r &+ 1)
              b2 = col.raw_bytes(r &+ 2)
              b3 = col.raw_bytes(r &+ 3)
              h0 = Hasher.xxh64_bytes(b0.to_unsafe, b0.size)
              h1 = Hasher.xxh64_bytes(b1.to_unsafe, b1.size)
              h2 = Hasher.xxh64_bytes(b2.to_unsafe, b2.size)
              h3 = Hasher.xxh64_bytes(b3.to_unsafe, b3.size)
              insert_hash(h0)
              insert_hash(h1)
              insert_hash(h2)
              insert_hash(h3)
              r &+= 4
            end
            while r < len
              raw = col.raw_bytes(r)
              insert_hash(Hasher.xxh64_bytes(raw.to_unsafe, raw.size))
              r &+= 1
            end
            return len.to_i64
          end
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            raw = col.raw_bytes(r)
            insert_hash(Hasher.xxh64_bytes(raw.to_unsafe, raw.size))
            inserted += 1_i64
          end
        else
          if selection.nil? && col.is_a?(Arrow::RunEndEncodedArray)
            col.each_run do |_, count, run|
              h = Hasher.hash_column_row(col.values, run) || next
              insert_hash(h)
              inserted += count
            end
            return inserted
          end
          each_physical_row(col.length, selection) do |r|
            if h = Hasher.hash_column_row(col, r)
              insert_hash(h)
              inserted += 1_i64
            end
          end
        end

        inserted
      ensure
        Arrow.keep_alive(col, selection)
      end

      # Inserts composite multi-column keys into the SBBF (skipping rows where any key is null).
      def insert_columns(cols : Array(Arrow::ColumnArray), selection : Arrow::SelectionVector? = nil) : Int64
        return insert_column(cols[0], selection) if cols.size == 1
        return 0_i64 if cols.empty?

        inserted = 0_i64
        each_physical_row(cols[0].length, selection) do |r|
          h = hash_composite_row(cols, r)
          if h
            insert_hash(h)
            inserted += 1_i64
          end
        end
        inserted
      ensure
        Arrow.keep_alive(cols, selection)
      end

      # Vectorized batch filter: probes every active row of `col` against this
      # SBBF and returns a `Arrow::SelectionVector` of matching physical row
      # indices (allocated from `pool`). Zero `String` allocations on `Utf8ViewArray`.
      def filter_column(
        col : Arrow::ColumnArray,
        selection : Arrow::SelectionVector? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::SelectionVector
        n = selection ? selection.length : col.length
        buf = Arrow::AlignedBuffer.allocate(n * sizeof(UInt32), pool: pool, zero: false)
        out_ptr = buf.as_ptr(UInt32)
        count = 0
        has_nulls = col.null_count > 0

        case col
        when Arrow::Int64Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            r = 0
            limit = len &- 3
            while r < limit
              h0 = Hasher.xxh64_u64(ptr[r].to_u64!)
              h1 = Hasher.xxh64_u64(ptr[r &+ 1].to_u64!)
              h2 = Hasher.xxh64_u64(ptr[r &+ 2].to_u64!)
              h3 = Hasher.xxh64_u64(ptr[r &+ 3].to_u64!)
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(h0) ? 1 : 0
              out_ptr[count] = (r &+ 1).to_u32
              count &+= might_contain_hash?(h1) ? 1 : 0
              out_ptr[count] = (r &+ 2).to_u32
              count &+= might_contain_hash?(h2) ? 1 : 0
              out_ptr[count] = (r &+ 3).to_u32
              count &+= might_contain_hash?(h3) ? 1 : 0
              r &+= 4
            end
            while r < len
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(Hasher.xxh64_u64(ptr[r].to_u64!)) ? 1 : 0
              r &+= 1
            end
          else
            each_physical_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(Hasher.hash_i64(ptr[r])) ? 1 : 0
            end
          end
        when Arrow::Int32Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            r = 0
            limit = len &- 3
            while r < limit
              h0 = Hasher.xxh64_u32(ptr[r].to_u32!)
              h1 = Hasher.xxh64_u32(ptr[r &+ 1].to_u32!)
              h2 = Hasher.xxh64_u32(ptr[r &+ 2].to_u32!)
              h3 = Hasher.xxh64_u32(ptr[r &+ 3].to_u32!)
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(h0) ? 1 : 0
              out_ptr[count] = (r &+ 1).to_u32
              count &+= might_contain_hash?(h1) ? 1 : 0
              out_ptr[count] = (r &+ 2).to_u32
              count &+= might_contain_hash?(h2) ? 1 : 0
              out_ptr[count] = (r &+ 3).to_u32
              count &+= might_contain_hash?(h3) ? 1 : 0
              r &+= 4
            end
            while r < len
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(Hasher.xxh64_u32(ptr[r].to_u32!)) ? 1 : 0
              r &+= 1
            end
          else
            each_physical_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(Hasher.hash_i32(ptr[r])) ? 1 : 0
            end
          end
        when Arrow::UInt64Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            r = 0
            limit = len &- 3
            while r < limit
              h0 = Hasher.xxh64_u64(ptr[r])
              h1 = Hasher.xxh64_u64(ptr[r &+ 1])
              h2 = Hasher.xxh64_u64(ptr[r &+ 2])
              h3 = Hasher.xxh64_u64(ptr[r &+ 3])
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(h0) ? 1 : 0
              out_ptr[count] = (r &+ 1).to_u32
              count &+= might_contain_hash?(h1) ? 1 : 0
              out_ptr[count] = (r &+ 2).to_u32
              count &+= might_contain_hash?(h2) ? 1 : 0
              out_ptr[count] = (r &+ 3).to_u32
              count &+= might_contain_hash?(h3) ? 1 : 0
              r &+= 4
            end
            while r < len
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(Hasher.xxh64_u64(ptr[r])) ? 1 : 0
              r &+= 1
            end
          else
            each_physical_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(Hasher.hash_u64(ptr[r])) ? 1 : 0
            end
          end
        when Arrow::UInt32Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            r = 0
            limit = len &- 3
            while r < limit
              h0 = Hasher.xxh64_u32(ptr[r])
              h1 = Hasher.xxh64_u32(ptr[r &+ 1])
              h2 = Hasher.xxh64_u32(ptr[r &+ 2])
              h3 = Hasher.xxh64_u32(ptr[r &+ 3])
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(h0) ? 1 : 0
              out_ptr[count] = (r &+ 1).to_u32
              count &+= might_contain_hash?(h1) ? 1 : 0
              out_ptr[count] = (r &+ 2).to_u32
              count &+= might_contain_hash?(h2) ? 1 : 0
              out_ptr[count] = (r &+ 3).to_u32
              count &+= might_contain_hash?(h3) ? 1 : 0
              r &+= 4
            end
            while r < len
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(Hasher.xxh64_u32(ptr[r])) ? 1 : 0
              r &+= 1
            end
          else
            each_physical_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(Hasher.hash_u32(ptr[r])) ? 1 : 0
            end
          end
        when Arrow::Float64Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            out_ptr[count] = r.to_u32
            count &+= might_contain?(ptr[r]) ? 1 : 0
          end
        when Arrow::Float32Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            out_ptr[count] = r.to_u32
            count &+= might_contain?(ptr[r]) ? 1 : 0
          end
        when Arrow::Utf8ViewArray
          if !has_nulls && selection.nil?
            len = col.length
            r = 0
            limit = len &- 3
            while r < limit
              b0 = col.raw_bytes(r)
              b1 = col.raw_bytes(r &+ 1)
              b2 = col.raw_bytes(r &+ 2)
              b3 = col.raw_bytes(r &+ 3)
              h0 = Hasher.xxh64_bytes(b0.to_unsafe, b0.size)
              h1 = Hasher.xxh64_bytes(b1.to_unsafe, b1.size)
              h2 = Hasher.xxh64_bytes(b2.to_unsafe, b2.size)
              h3 = Hasher.xxh64_bytes(b3.to_unsafe, b3.size)
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(h0) ? 1 : 0
              out_ptr[count] = (r &+ 1).to_u32
              count &+= might_contain_hash?(h1) ? 1 : 0
              out_ptr[count] = (r &+ 2).to_u32
              count &+= might_contain_hash?(h2) ? 1 : 0
              out_ptr[count] = (r &+ 3).to_u32
              count &+= might_contain_hash?(h3) ? 1 : 0
              r &+= 4
            end
            while r < len
              raw = col.raw_bytes(r)
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(Hasher.xxh64_bytes(raw.to_unsafe, raw.size)) ? 1 : 0
              r &+= 1
            end
          else
            each_physical_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              raw = col.raw_bytes(r)
              out_ptr[count] = r.to_u32
              count &+= might_contain_hash?(Hasher.hash_bytes(raw.to_unsafe, raw.size)) ? 1 : 0
            end
          end
        when Arrow::BinaryViewArray
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            raw = col.raw_bytes(r)
            out_ptr[count] = r.to_u32
            count &+= might_contain_hash?(Hasher.hash_bytes(raw.to_unsafe, raw.size)) ? 1 : 0
          end
        else
          if selection.nil? && col.is_a?(Arrow::RunEndEncodedArray)
            col.each_run do |row, repeats, run|
              next unless cell_might_match?(col.values, run)
              repeats.times { |i| out_ptr[count &+ i] = (row &+ i).to_u32 }
              count &+= repeats
            end
          else
            each_physical_row(col.length, selection) do |r|
              out_ptr[count] = r.to_u32
              count &+= cell_might_match?(col, r) ? 1 : 0
            end
          end
        end

        Arrow::SelectionVector.new(buf, count)
      ensure
        Arrow.keep_alive(col, selection)
      end

      # Alias for `filter_column`.
      @[AlwaysInline]
      def probe_column(
        col : Arrow::ColumnArray,
        selection : Arrow::SelectionVector? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::SelectionVector
        filter_column(col, selection, pool)
      end

      # Vectorized composite multi-key batch filter.
      def filter_columns(
        cols : Array(Arrow::ColumnArray),
        selection : Arrow::SelectionVector? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::SelectionVector
        return filter_column(cols[0], selection, pool) if cols.size == 1

        n = selection ? selection.length : (cols.empty? ? 0 : cols[0].length)
        buf = Arrow::AlignedBuffer.allocate(n * sizeof(UInt32), pool: pool, zero: false)
        out_ptr = buf.as_ptr(UInt32)
        count = 0

        if !cols.all? { |col| hashable?(col) }
          # `insert_columns` could not record these keys, so no row is ruled out.
          each_physical_row(cols[0].length, selection) do |r|
            next if cols.any?(&.null?(r))
            out_ptr[count] = r.to_u32
            count += 1
          end
        elsif !cols.empty?
          each_physical_row(cols[0].length, selection) do |r|
            if h = hash_composite_row(cols, r)
              if might_contain_hash?(h)
                out_ptr[count] = r.to_u32
                count += 1
              end
            end
          end
        end

        Arrow::SelectionVector.new(buf, count)
      ensure
        Arrow.keep_alive(selection, cols)
      end

      @[AlwaysInline]
      private def hash_composite_row(cols : Array(Arrow::ColumnArray), r : Int32) : UInt64?
        h0 = hash_key_cell(cols[0], r)
        return nil unless h0
        acc = h0
        i = 1
        while i < cols.size
          hi = hash_key_cell(cols[i], r)
          return nil unless hi
          acc = Hasher.combine(acc, hi)
          i += 1
        end
        acc
      ensure
        Arrow.keep_alive(cols)
      end

      # Hashes one cell of a composite key so that equal floats hash alike.
      @[AlwaysInline]
      private def hash_key_cell(col : Arrow::ColumnArray, r : Int32) : UInt64?
        return nil if col.null?(r)
        case col
        when Arrow::Float64Array
          v = col.raw_value(r)
          Hasher.hash_f64(v == 0 ? 0.0 : (v.nan? ? Float64::NAN : v))
        when Arrow::Float32Array
          v = col.raw_value(r)
          Hasher.hash_f32(v == 0 ? 0.0_f32 : (v.nan? ? Float32::NAN : v))
        when Arrow::Float16Array
          v = col.raw_value(r)
          Hasher.hash_f16(v == Arrow::Float16.zero ? Arrow::Float16.zero : (v.nan? ? Arrow::Float16.new(Float32::NAN) : v))
        when Arrow::ConstantArray      then hash_key_cell(col.value, 0)
        when Arrow::DictionaryArray    then hash_key_cell(col.values, col.keys.raw_value(r))
        when Arrow::RunEndEncodedArray then hash_key_cell(col.values, col.physical_index(r))
        else                                Hasher.hash_column_row(col, r)
        end
      ensure
        Arrow.keep_alive(col)
      end

      # Whether cell `r` may have been inserted. A type that cannot be hashed was
      # never inserted, so its non-null cells are never ruled out.
      private def cell_might_match?(col : Arrow::ColumnArray, r : Int32) : Bool
        return false if col.null?(r)
        case col
        when Arrow::Float64Array       then might_contain?(col.raw_value(r))
        when Arrow::Float32Array       then might_contain?(col.raw_value(r))
        when Arrow::Float16Array       then might_contain?(col.raw_value(r))
        when Arrow::ConstantArray      then cell_might_match?(col.value, 0)
        when Arrow::DictionaryArray    then cell_might_match?(col.values, col.keys.raw_value(r))
        when Arrow::RunEndEncodedArray then cell_might_match?(col.values, col.physical_index(r))
        else
          h = Hasher.hash_column_row(col, r)
          h.nil? || might_contain_hash?(h)
        end
      ensure
        Arrow.keep_alive(col)
      end

      private def hashable?(col : Arrow::ColumnArray) : Bool
        case col
        when Arrow::ConstantArray      then hashable?(col.value)
        when Arrow::DictionaryArray    then hashable?(col.values)
        when Arrow::RunEndEncodedArray then hashable?(col.values)
        else
          kind = col.data_type.kind
          Hasher.supported_type?(col.data_type) || kind.decimal32? || kind.decimal64? || kind.date64?
        end
      end

      @[AlwaysInline]
      private def each_physical_row(length : Int32, selection : Arrow::SelectionVector?, &)
        if sel = selection
          sel_ptr = sel.indices_ptr
          sel.length.times do |i|
            yield sel_ptr[i].to_i32
          end
        else
          length.times do |r|
            yield r
          end
        end
      ensure
        Arrow.keep_alive(selection)
      end
    end

    # Thread-safe in-memory cache of decoded `SplitBlockBloomFilter`s keyed by
    # `{file_path, row_group_index, column_index}`. When its entries take up more than
    # `#max_bytes`, the ones that were used least recently go.
    #
    # ```
    # cache = Arrow::Stats::BloomFilterCache.new(max_bytes: 64_i64 * 1024 * 1024)
    # bf = cache.fetch("data.parquet", 0, 1) do
    #   Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(100_i64)
    # end
    # cache.size # => 1
    # ```
    class BloomFilterCache
      private struct Entry
        getter filter : SplitBlockBloomFilter?
        getter bytes : Int64

        def initialize(@filter : SplitBlockBloomFilter?, @bytes : Int64)
        end
      end

      # Default of `#max_bytes`.
      DEFAULT_MAX_BYTES = 256_i64 * 1024 * 1024

      # Approximate memory that an entry takes up besides its path and filter.
      private ENTRY_BYTES = 192_i64

      # Approximate memory that entries may take up.
      getter max_bytes : Int64

      @lock = Sync::Mutex.new
      # From the least to the most recently used.
      @entries = Hash({String, Int32, Int32}, Entry).new
      @bytes = 0_i64
      @hits = Atomic(Int64).new(0_i64)
      @misses = Atomic(Int64).new(0_i64)

      # Creates an empty cache.
      def initialize(@max_bytes : Int64 = DEFAULT_MAX_BYTES)
      end

      # Total cache hits observed across `#fetch` calls.
      def hits : Int64
        @hits.get(:relaxed)
      end

      # Total cache misses observed across `#fetch` calls.
      def misses : Int64
        @misses.get(:relaxed)
      end

      # Number of cached `{path, row_group_idx, col_idx}` entries (including cached `nil` misses).
      def size : Int32
        @lock.synchronize { @entries.size }
      end

      # Returns approximately how much memory the entries take up.
      def bytes : Int64
        @lock.synchronize { @bytes }
      end

      # Removes all cached Bloom filter entries.
      def clear : Nil
        @lock.synchronize do
          @entries.clear
          @bytes = 0_i64
        end
      end

      # Returns the cached `SplitBlockBloomFilter` for `{path, row_group_idx, col_idx}`,
      # or invokes the block to load and cache it (including negative `nil` results).
      def fetch(
        path : String,
        row_group_idx : Int32,
        col_idx : Int32,
        & : -> SplitBlockBloomFilter?
      ) : SplitBlockBloomFilter?
        key = {path, row_group_idx, col_idx}
        if cached = find(key)
          @hits.add(1_i64, :relaxed)
          return cached.filter
        end
        @misses.add(1_i64, :relaxed)
        loaded = yield
        store(key, Entry.new(loaded, ENTRY_BYTES + path.bytesize + (loaded.try(&.num_bytes) || 0)))
        loaded
      end

      private def find(key : {String, Int32, Int32}) : Entry?
        @lock.synchronize do
          entry = @entries[key]? || return nil
          unless @entries.last_key? == key
            @entries.delete(key)
            @entries[key] = entry
          end
          entry
        end
      end

      private def store(key : {String, Int32, Int32}, entry : Entry) : Nil
        @lock.synchronize do
          remove(key)
          return if entry.bytes > @max_bytes
          @entries[key] = entry
          @bytes += entry.bytes
          while @bytes > @max_bytes
            remove(@entries.first_key)
          end
        end
      end

      private def remove(key : {String, Int32, Int32}) : Nil
        @entries.delete(key).try { |entry| @bytes -= entry.bytes }
      end
    end
  end
end
