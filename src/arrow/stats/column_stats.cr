module Arrow
  module Stats
    # Summary statistics for a single column across a batch, row group, stripe, or file.
    struct ColumnStats
      getter null_count : Int64
      getter min : Arrow::PredicateValue
      getter max : Arrow::PredicateValue
      getter distinct_count : Int64?
      getter nan_count : Int64

      def initialize(
        @null_count : Int64 = 0_i64,
        @min : Arrow::PredicateValue = nil,
        @max : Arrow::PredicateValue = nil,
        @distinct_count : Int64? = nil,
        @nan_count : Int64 = 0_i64,
      )
      end

      def has_nulls? : Bool
        @null_count > 0_i64
      end

      def all_null?(row_count : Int64) : Bool
        row_count > 0_i64 && @null_count >= row_count
      end

      def has_bounds? : Bool
        !@min.nil? && !@max.nil?
      end

      def merge(other : ColumnStats) : ColumnStats
        merged_nulls = @null_count + other.null_count
        merged_nans = @nan_count + other.nan_count

        merged_min : Arrow::PredicateValue = if @min.nil?
          other.min
        elsif other.min.nil?
          @min
        elsif cmp = Arrow::Predicate.compare_values(@min, other.min)
          cmp <= 0 ? @min : other.min
        else
          nil
        end

        merged_max : Arrow::PredicateValue = if @max.nil?
          other.max
        elsif other.max.nil?
          @max
        elsif cmp = Arrow::Predicate.compare_values(@max, other.max)
          cmp >= 0 ? @max : other.max
        else
          nil
        end

        ColumnStats.new(
          null_count: merged_nulls,
          min: merged_min,
          max: merged_max,
          distinct_count: nil,
          nan_count: merged_nans,
        )
      end
    end

    # Per-column statistics and total row count for a table, file, or batch sequence.
    struct TableStats
      getter row_count : Int64
      getter columns : Hash(String, ColumnStats)

      def initialize(
        @row_count : Int64 = 0_i64,
        @columns : Hash(String, ColumnStats) = {} of String => ColumnStats,
      )
      end

      def [](name : String) : ColumnStats
        @columns[name]
      end

      def []?(name : String) : ColumnStats?
        @columns[name]?
      end

      def merge(other : TableStats) : TableStats
        merged = Hash(String, ColumnStats).new(initial_capacity: Math.max(@columns.size, other.columns.size))
        @columns.each do |name, st|
          if ost = other.columns[name]?
            merged[name] = st.merge(ost)
          else
            merged[name] = st
          end
        end
        other.columns.each do |name, ost|
          merged[name] = ost unless merged.has_key?(name)
        end
        TableStats.new(@row_count + other.row_count, merged)
      end
    end
  end
end
