module Arrow
  module Stats
    # Summary statistics for a single column across a batch, row group, stripe, or file.
    #
    # ```
    # a = Arrow::Stats::ColumnStats.new(null_count: 1_i64, min: 10_i64, max: 50_i64)
    # b = Arrow::Stats::ColumnStats.new(null_count: 0_i64, min: 5_i64, max: 30_i64)
    # merged = a.merge(b)
    # merged.min        # => 5_i64
    # merged.max        # => 50_i64
    # merged.null_count # => 1_i64
    # ```
    struct ColumnStats
      # Total number of null values observed in this column.
      getter null_count : Int64
      # Observed minimum non-null, non-NaN value (or `nil` if unknown / all-null).
      getter min : Arrow::PredicateValue
      # Observed maximum non-null, non-NaN value (or `nil` if unknown / all-null).
      getter max : Arrow::PredicateValue
      # Optional number of distinct values (NDV), when available.
      getter distinct_count : Int64?
      # Total number of IEEE-754 `NaN` values observed (for floating-point columns).
      getter nan_count : Int64

      # Creates a `ColumnStats` summary with optional `null_count`, `min`, `max`,
      # `distinct_count`, and `nan_count`.
      def initialize(
        @null_count : Int64 = 0_i64,
        @min : Arrow::PredicateValue = nil,
        @max : Arrow::PredicateValue = nil,
        @distinct_count : Int64? = nil,
        @nan_count : Int64 = 0_i64,
      )
      end

      # Returns `true` if at least one null value was observed.
      def has_nulls? : Bool
        @null_count > 0_i64
      end

      # Returns `true` if every row in a `row_count`-row chunk is null.
      def all_null?(row_count : Int64) : Bool
        row_count > 0_i64 && @null_count >= row_count
      end

      # Returns `true` if both `#min` and `#max` bounds are known.
      def has_bounds? : Bool
        !@min.nil? && !@max.nil?
      end

      # Merges `self` with `other`, widening `[min, max]` bounds and summing
      # `null_count` and `nan_count`.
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
    #
    # ```
    # st = Arrow::Stats::TableStats.new(
    #   row_count: 100_i64,
    #   columns: {"id" => Arrow::Stats::ColumnStats.new(min: 1_i64, max: 100_i64)},
    # )
    # st["id"].max # => 100_i64
    # ```
    struct TableStats
      # Total logical rows covered by these statistics.
      getter row_count : Int64
      # Map from column name to its aggregated `ColumnStats`.
      getter columns : Hash(String, ColumnStats)

      # Creates a `TableStats` with `row_count` and per-column `ColumnStats` map.
      def initialize(
        @row_count : Int64 = 0_i64,
        @columns : Hash(String, ColumnStats) = {} of String => ColumnStats,
      )
      end

      # Returns the `ColumnStats` for `name`, raising `KeyError` if absent.
      def [](name : String) : ColumnStats
        @columns[name]
      end

      # Returns the `ColumnStats` for `name`, or `nil` if absent.
      def []?(name : String) : ColumnStats?
        @columns[name]?
      end

      # Merges `self` with `other`, summing `row_count` and merging per-column stats.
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
