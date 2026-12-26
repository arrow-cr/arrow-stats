module Arrow
  module Stats
    # Smallest and largest of the integers added so far.
    # :nodoc:
    struct IntegerExtremes(T)
      getter min : T = T::MAX
      getter max : T = T::MIN

      def initialize
      end

      def add(values : Pointer(T), count : Int32) : Nil
        # Locals, so that LLVM keeps them in registers.
        low, high = @min, @max
        i = 0
        while i < count
          value = values[i]
          low = value < low ? value : low
          high = value > high ? value : high
          i &+= 1
        end
        @min, @max = low, high
      end

      def nan_count : Int64
        0_i64
      end

      # What may stand in for nulls among `values`, whose first valid one is at `index`.
      def self.filler(values : Pointer(T), index : Int32) : T
        values[index]
      end
    end

    # Smallest and largest of the floats added so far, leaving out NaNs but counting them.
    # :nodoc:
    struct FloatExtremes(T)
      # LLVM will not reorder float comparisons, so this keeps one result per SIMD lane
      # to let it vectorize them regardless.
      private LANES = 8

      @lows : StaticArray(T, LANES)
      @highs : StaticArray(T, LANES)
      getter nan_count = 0_i64

      def initialize
        @lows = StaticArray(T, LANES).new(T::INFINITY)
        @highs = StaticArray(T, LANES).new(-T::INFINITY)
      end

      def add(values : Pointer(T), count : Int32) : Nil
        lows, highs = @lows, @highs
        # As wide as the values, for the same reason.
        numbers = {% if T == Float32 %} StaticArray(UInt32, LANES).new(0) {% else %} StaticArray(UInt64, LANES).new(0) {% end %}
        whole = count & ~(LANES - 1)
        i = 0_i64
        while i < whole
          lane = 0
          while lane < LANES
            value = values[i &+ lane]
            low, high = lows.to_unsafe[lane], highs.to_unsafe[lane]
            lows.to_unsafe[lane] = value < low ? value : low
            highs.to_unsafe[lane] = value > high ? value : high
            numbers.to_unsafe[lane] &+= value == value ? 1 : 0
            lane &+= 1
          end
          i &+= LANES
        end
        while i < count
          value = values[i]
          lows.to_unsafe[0] = value if value < lows.to_unsafe[0]
          highs.to_unsafe[0] = value if value > highs.to_unsafe[0]
          numbers.to_unsafe[0] &+= 1 if value == value
          i &+= 1
        end
        @lows, @highs = lows, highs
        @nan_count &+= count.to_i64 &- numbers.sum(0_i64)
      end

      def min : T
        @lows.min
      end

      def max : T
        @highs.max
      end

      # As for `IntegerExtremes`, but the stand-ins are part of `#nan_count`.
      def self.filler(values : Pointer(T), index : Int32) : T
        T::NAN
      end
    end
  end
end
