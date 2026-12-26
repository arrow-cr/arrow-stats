require "arrow-array"
require "./sbbf"

module Arrow
  module Stats
    # Estimates the number of distinct values in a stream with a HyperLogLog sketch of
    # fixed size, which can be merged with others and stored.
    #
    # A sketch of precision `p` takes `2 ** p` bytes. Its estimate has a relative standard
    # error of `1.04 / sqrt(2 ** p)`: 1.6 % at the default of 12, so that about 95 % of the
    # estimates lie within 3.3 % of the truth and nearly all within 5 %. That holds from
    # no values to billions, without correction tables, thanks to the estimator of Ertl,
    # "New cardinality estimation algorithms for HyperLogLog sketches" (2017).
    #
    # Nulls are not counted. NaNs count as one value, zeros of either sign as another, and
    # integers and floats of any width by their value.
    #
    # ```
    # pool = Arrow::MemoryPool.new
    # column = Arrow::Int64Array.from_values(Array.new(10_000) { |i| (i % 2500).to_i64 }, pool: pool)
    # sketch = Arrow::Stats::DistinctSketch.new
    # sketch.insert_column(column)
    # sketch.distinct_count # => about 2500
    # restored = Arrow::Stats::DistinctSketch.from_bytes(sketch.to_bytes)
    # restored.merge(sketch).distinct_count == sketch.distinct_count # => true
    # column.release
    # ```
    class DistinctSketch
      MIN_PRECISION =  4
      MAX_PRECISION = 18

      private DEFAULT_PRECISION = 12
      private MAGIC             = "AHL1".to_slice
      private NULL_HASH         = 0x9AE16A3B2F90404F_u64

      # Base 2 logarithm of the number of registers.
      getter precision : Int32
      # Longest run of zeros, plus one, seen by each register.
      @registers : Bytes

      # Creates an empty sketch. Raises `ArgumentError` for a `precision` outside 4 to 18.
      def initialize(@precision : Int32 = DEFAULT_PRECISION)
        unless MIN_PRECISION <= @precision <= MAX_PRECISION
          raise ArgumentError.new("Precision must be in #{MIN_PRECISION}..#{MAX_PRECISION}, got #{@precision}")
        end
        @registers = Bytes.new(1 << @precision)
      end

      # Relative standard error of `#estimate`.
      def relative_error : Float64
        1.04 / Math.sqrt(@registers.size)
      end

      # Whether nothing was inserted.
      def empty? : Bool
        @registers.all?(&.zero?)
      end

      # Forgets everything inserted so far.
      def clear : Nil
        @registers.fill(0_u8)
      end

      # Adds one value.
      def insert(value : Int | Float32 | Float64 | Bool | String | Bytes) : Nil
        insert_hash(DistinctSketch.hash(value))
      end

      # Adds a value by its hash, whose 64 bits must be uniformly distributed. Sketches
      # can only be merged if equal values have equal hashes in both.
      @[AlwaysInline]
      def insert_hash(hash : UInt64) : Nil
        index = hash.unsafe_shr(64 &- @precision)
        # The set bit limits the run of zeros to the bits that are left.
        rest = hash.unsafe_shl(@precision) | 1_u64.unsafe_shl(@precision &- 1)
        rank = (rest.leading_zeros_count &+ 1).to_u8!
        registers = @registers.to_unsafe
        registers[index] = rank if rank > registers[index]
      end

      # Adds the non-null rows of `column`, or those among them that `selection` selects.
      # Rows of lists, structs and maps count by their contents.
      def insert_column(column : Arrow::ColumnArray, selection : Arrow::SelectionVector? = nil) : Nil
        return if column.length == 0 || selection.try(&.length.zero?)

        case column
        when Arrow::NullColumnArray
        when Arrow::ConstantArray
          insert_column(column.value)
        when Arrow::DictionaryArray
          insert_dictionary(column, selection)
        when Arrow::RunEndEncodedArray
          insert_runs(column, selection)
        when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array,
             Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array,
             Arrow::Float32Array, Arrow::Float64Array
          insert_values(column, selection)
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          each_valid_row(column, selection) do |row|
            bytes = column.raw_bytes(row)
            insert_hash(Hasher.xxh64_bytes(bytes.to_unsafe, bytes.size))
          end
        else
          each_valid_row(column, selection) { |row| insert_hash(DistinctSketch.hash_row(column, row)) }
        end
      ensure
        Arrow.keep_alive(column)
      end

      # Estimated number of distinct values.
      def estimate : Float64
        size = @registers.size.to_f64
        counts = StaticArray(Int32, 66).new(0)
        @registers.each { |rank| counts[rank] += 1 }

        highest = 64 - @precision
        z = size * tau(1.0 - counts[highest + 1] / size)
        highest.downto(1) { |rank| z = 0.5 * (z + counts[rank]) }
        z += size * sigma(counts[0] / size)
        size / z * size / (2.0 * Math.log(2.0))
      end

      # `#estimate` as a whole number, for `ColumnStats#distinct_count`.
      def distinct_count : Int64
        estimate = self.estimate
        estimate < Int64::MAX.to_f64 ? estimate.round.to_i64 : Int64::MAX
      end

      # Adds everything `other` has seen. Raises `ArgumentError` if `other` is less precise;
      # see `#merge`.
      def merge!(other : DistinctSketch) : self
        finer = other.precision - @precision
        raise ArgumentError.new("Cannot merge a sketch of precision #{other.precision} into one of #{@precision}") if finer < 0

        other.registers.each_with_index do |rank, index|
          next if rank == 0
          if finer > 0
            # The registers' extra index bits come first in what this sketch counts zeros of.
            extra = index & ((1 << finer) - 1)
            rank = extra == 0 ? rank + finer : (extra.leading_zeros_count - (32 - finer) + 1).to_u8
            index >>= finer
          end
          @registers[index] = rank if rank > @registers[index]
        end
        self
      end

      # Returns a sketch of everything either has seen, as precise as the less precise one.
      def merge(other : DistinctSketch) : DistinctSketch
        DistinctSketch.new(Math.min(@precision, other.precision)).merge!(self).merge!(other)
      end

      def dup : DistinctSketch
        DistinctSketch.new(@precision).merge!(self)
      end

      def ==(other : DistinctSketch) : Bool
        @registers == other.registers
      end

      def_hash @registers

      # Serializes the sketch: the bytes `AHL1`, one byte for the precision, then the
      # registers. The format covers how values are hashed.
      def to_bytes : Bytes
        bytes = Bytes.new(MAGIC.size + 1 + @registers.size)
        MAGIC.copy_to(bytes)
        bytes[MAGIC.size] = @precision.to_u8
        @registers.copy_to(bytes + MAGIC.size + 1)
        bytes
      end

      # Reads what `#to_bytes` wrote. Raises `Arrow::Error` for anything else.
      def self.from_bytes(bytes : Bytes) : DistinctSketch
        header = MAGIC.size + 1
        raise Error.new("Not a distinct count sketch") unless bytes.size > header && bytes[0, MAGIC.size] == MAGIC
        precision = bytes[MAGIC.size].to_i32
        unless MIN_PRECISION <= precision <= MAX_PRECISION && bytes.size == header + (1 << precision)
          raise Error.new("Invalid distinct count sketch of precision #{precision} in #{bytes.size} bytes")
        end
        sketch = new(precision)
        registers = bytes + header
        if registers.any? { |rank| rank > 65 - precision }
          raise Error.new("Distinct count sketch has a register out of range")
        end
        registers.copy_to(sketch.registers)
        sketch
      end

      protected def registers : Bytes
        @registers
      end

      # :nodoc:
      @[AlwaysInline]
      def self.hash(value : Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64) : UInt64
        Hasher.xxh64_u64(value.to_u64!)
      end

      # :nodoc:
      def self.hash(value : Int) : UInt64
        return hash(value.to_i64!) if Int64::MIN <= value <= Int64::MAX
        wide = value.to_i128
        Hasher.combine(hash(wide.to_u64!), hash((wide >> 64).to_u64!))
      end

      # :nodoc:
      def self.hash(value : Arrow::Int256) : UInt64
        return hash(value.lo.to_i128!) if value.hi == (value.lo.to_i128! >> 127)
        Hasher.combine(hash(value.lo.to_i128!), hash(value.hi))
      end

      # :nodoc:
      def self.hash(value : Arrow::Float16) : UInt64
        hash(value.to_f32)
      end

      # :nodoc:
      @[AlwaysInline]
      def self.hash(value : Float32 | Float64) : UInt64
        # Adding zero turns -0.0 into 0.0.
        bits = value == value ? (value.to_f64 + 0.0).unsafe_as(UInt64) : Float64::NAN.unsafe_as(UInt64)
        Hasher.xxh64_u64(bits)
      end

      # :nodoc:
      def self.hash(value : Bool) : UInt64
        Hasher.xxh64_u64(value ? 1_u64 : 0_u64)
      end

      # :nodoc:
      def self.hash(value : String | Bytes) : UInt64
        bytes = value.to_slice
        Hasher.xxh64_bytes(bytes.to_unsafe, bytes.size)
      end

      # :nodoc:
      def self.hash_row(column : Arrow::ColumnArray, row : Int32) : UInt64
        return NULL_HASH if Hasher.null_value?(column, row)
        case column
        when Arrow::ConstantArray      then hash_row(column.value, 0)
        when Arrow::DictionaryArray    then hash_row(column.values, column.key_at(row))
        when Arrow::RunEndEncodedArray then hash_row(column.values, column.physical_index(row))
        when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array,
             Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array,
             Arrow::Float32Array, Arrow::Float64Array, Arrow::Float16Array, Arrow::BooleanArray,
             Arrow::Decimal128Array, Arrow::Int256Array
          hash(column.raw_value(row))
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray, Arrow::FixedSizeBinaryArray
          hash(column.raw_bytes(row))
        when Arrow::IntervalArray
          width = column.byte_width
          Hasher.xxh64_bytes(column.values.data_ptr + row.to_i64 * width, width)
        when Arrow::StructArray
          column.children.reduce(hash(column.children.size)) { |sum, child| Hasher.combine(sum, hash_row(child, row)) }
        when Arrow::UnionArray
          child, index = column.locate(row)
          Hasher.combine(hash(column.type_id(row)), hash_row(child, index))
        when Arrow::ListArray then hash_items(column.offsets, column.offset, column.values, row)
        when Arrow::MapArray  then hash_items(column.offsets, column.offset, column.entries, row)
        when Arrow::FixedSizeListArray, Arrow::ListViewArray
          hash_items(column.values, *column.value_range(row))
        else
          raise UnsupportedError.new("Cannot count distinct values of #{column.data_type}")
        end
      ensure
        Arrow.keep_alive(column)
      end

      private def self.hash_items(offsets : Arrow::AlignedBuffer, offset : Int32, items : Arrow::ColumnArray, row : Int32) : UInt64
        first = offsets.as_ptr(Int32)[offset + row]
        last = offsets.as_ptr(Int32)[offset + row + 1]
        hash_items(items, first, last)
      end

      private def self.hash_items(items : Arrow::ColumnArray, first : Int32, last : Int32) : UInt64
        (first...last).reduce(hash(last - first)) { |sum, item| Hasher.combine(sum, hash_row(items, item)) }
      end

      private def insert_values(column : Arrow::PrimitiveArray(T), selection : Arrow::SelectionVector?) : Nil forall T
        values = column.values_ptr
        each_valid_row(column, selection) { |row| insert_hash(DistinctSketch.hash(values[row])) }
      ensure
        Arrow.keep_alive(column)
      end

      # Hashes each referenced value once.
      private def insert_dictionary(column : Arrow::DictionaryArray, selection : Arrow::SelectionVector?) : Nil
        values = column.values
        used = Array(Bool).new(values.length, false)
        each_valid_row(column, selection) do |row|
          key = column.keys.raw_value(row)
          unless 0 <= key < used.size
            raise IndexOutOfBoundsError.new("Dictionary key #{key} out of bounds for dictionary size #{used.size}")
          end
          used.to_unsafe[key] = true
        end
        used.each_with_index do |referenced, key|
          insert_hash(DistinctSketch.hash_row(values, key)) if referenced && !Hasher.null_value?(values, key)
        end
      end

      # Likewise.
      private def insert_runs(column : Arrow::RunEndEncodedArray, selection : Arrow::SelectionVector?) : Nil
        values = column.values
        previous = -1
        insert_run = ->(run : Int32) do
          insert_hash(DistinctSketch.hash_row(values, run)) unless run == previous || Hasher.null_value?(values, run)
          previous = run
        end
        if selection
          selection.length.times { |i| insert_run.call(column.physical_index(selection[i].to_i32)) }
        else
          column.each_run { |_, _, run| insert_run.call(run) }
        end
      end

      private def each_valid_row(column : Arrow::ColumnArray, selection : Arrow::SelectionVector?, & : Int32 ->) : Nil
        validity = column.validity if column.null_count > 0
        count = selection ? selection.length : column.length
        i = 0
        while i < count
          row = selection ? selection[i].to_i32 : i
          yield row unless validity && validity.null?(row)
          i &+= 1
        end
      end

      # See the paper for what these two series are.
      private def sigma(x : Float64) : Float64
        return Float64::INFINITY if x == 1.0
        y = 1.0
        z = x
        loop do
          x *= x
          previous = z
          z += x * y
          y += y
          return z if z == previous
        end
      end

      private def tau(x : Float64) : Float64
        return 0.0 if x == 0.0 || x == 1.0
        y = 1.0
        z = 1.0 - x
        loop do
          x = Math.sqrt(x)
          previous = z
          y *= 0.5
          z -= (1.0 - x) ** 2 * y
          return z / 3.0 if z == previous
        end
      end
    end
  end
end
