module Arrow
  module Stats
    # Summary statistics for a single column across a batch, row group, stripe, or file.
    #
    # Every part may be unknown. A `nil` bound says nothing about the values, and
    # `#null_count_known?` and `#nan_count_known?` tell whether those counts are exact or
    # only the least there may be. `Pruner` never relies on what is unknown.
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
      # Tells an omitted count from an unknown one.
      private OMITTED = Int64::MIN

      # Number of null values, or the least there may be unless `#null_count_known?`.
      getter null_count : Int64
      # Lower bound of the non-null, non-NaN values, or `nil` if there are none or it is unknown.
      getter min : Arrow::PredicateValue
      # Upper bound of the non-null, non-NaN values, or `nil` if there are none or it is unknown.
      getter max : Arrow::PredicateValue
      # Optional number of distinct values (NDV), when available. See `DistinctSketch`.
      getter distinct_count : Int64?
      # Number of IEEE-754 `NaN` values (for floating-point columns), or the least there
      # may be unless `#nan_count_known?`.
      getter nan_count : Int64
      # Whether `#null_count` is exact.
      getter? null_count_known : Bool
      # Whether `#nan_count` is exact.
      getter? nan_count_known : Bool
      # Whether these are the statistics of no rows at all, as made by `ColumnStats.new`
      # without arguments. Merging them changes nothing.
      getter? empty : Bool

      # Creates a `ColumnStats` summary. A count left out is zero; pass `nil` for an
      # unknown one, as which a negative one also counts. Without any argument, the statistics describe no rows (`#empty?`).
      def initialize(
        null_count : Int64? = OMITTED,
        @min : Arrow::PredicateValue = nil,
        @max : Arrow::PredicateValue = nil,
        @distinct_count : Int64? = nil,
        nan_count : Int64? = OMITTED,
      )
        @empty = null_count == OMITTED && nan_count == OMITTED && @min.nil? && @max.nil? && @distinct_count.nil?
        @null_count, @null_count_known = count(null_count)
        @nan_count, @nan_count_known = count(nan_count)
      end

      protected def initialize(
        *,
        @null_count : Int64,
        @null_count_known : Bool,
        @nan_count : Int64,
        @nan_count_known : Bool,
        @min : Arrow::PredicateValue,
        @max : Arrow::PredicateValue,
      )
        @distinct_count = nil
        @empty = false
      end

      private def count(given : Int64?) : {Int64, Bool}
        return {0_i64, true} if given == OMITTED
        given && given >= 0 ? {given, true} : {0_i64, false}
      end

      # Creates the `ColumnStats` of a `data_type` column from what a file format reports.
      #
      # Use this for formats such as Parquet, Delta or DuckLake, whose statistics leave
      # NaN out without saying so: `nan_count` of a floating-point column is unknown
      # unless given, so that the `Pruner` keeps chunks where a NaN row could match. Pass
      # `nil` for whatever the file does not state. Negative counts, and bounds that are
      # NaN or the wrong way round, are invalid and taken as unknown.
      #
      # ```
      # type = Arrow::DataType.float64
      # stats = Arrow::Stats::ColumnStats.reported(type, min: 5.0, max: 5.0, null_count: 0_i64)
      # columns = {"x" => stats}
      # Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.eq("x", 6.0), 10_i64, columns)  # => true
      # Arrow::Stats::Pruner.can_prune?(Arrow::Predicate.neq("x", 5.0), 10_i64, columns) # => false
      # ```
      def self.reported(
        data_type : Arrow::DataType,
        *,
        min : Arrow::PredicateValue,
        max : Arrow::PredicateValue,
        null_count : Int64?,
        nan_count : Int64? = nil,
        distinct_count : Int64? = nil,
      ) : ColumnStats
        order = min.nil? || max.nil? ? 0 : Arrow::Predicate.compare_values(min, max) || 1
        min = max = nil if order > 0 || nan?(min) || nan?(max)
        new(
          null_count: null_count,
          min: min,
          max: max,
          distinct_count: distinct_count && distinct_count >= 0 ? distinct_count : nil,
          nan_count: data_type.float? ? nan_count : 0_i64,
        )
      end

      private def self.nan?(value : Arrow::PredicateValue) : Bool
        value.is_a?(Float32 | Float64) && value.nan?
      end

      # Returns these statistics with another `#distinct_count`.
      def with_distinct_count(distinct_count : Int64?) : ColumnStats
        ColumnStats.new(
          null_count: @null_count_known ? @null_count : nil,
          min: @min,
          max: @max,
          distinct_count: distinct_count,
          nan_count: @nan_count_known ? @nan_count : nil,
        )
      end

      # Returns these statistics with unknown bounds.
      def without_bounds : ColumnStats
        ColumnStats.new(
          null_count: @null_count,
          null_count_known: @null_count_known,
          nan_count: @nan_count,
          nan_count_known: @nan_count_known,
          min: nil,
          max: nil,
        )
      end

      # Returns `true` if there is at least one null value. See also `#may_have_nulls?`.
      def has_nulls? : Bool
        @null_count > 0_i64
      end

      # Returns `false` only if there are certainly no null values.
      def may_have_nulls? : Bool
        @null_count > 0_i64 || !@null_count_known
      end

      # Returns `false` only if there are certainly no NaN values.
      def may_have_nans? : Bool
        @nan_count > 0_i64 || !@nan_count_known
      end

      # Returns `true` if every row in a `row_count`-row chunk is certainly null.
      def all_null?(row_count : Int64) : Bool
        row_count > 0_i64 && @null_count >= row_count
      end

      # Returns `true` if both `#min` and `#max` bounds are known.
      def has_bounds? : Bool
        !@min.nil? && !@max.nil?
      end

      # Merges `self` with `other`, widening `[min, max]` bounds and summing
      # `null_count` and `nan_count`.
      #
      # Whatever is unknown on either side is unknown in the result, unless that side is
      # `#empty?`. A side without a bound may hold only nulls and NaNs, which this cannot
      # tell: use `#merge(other, rows, other_rows)` to keep the other side's bound then.
      def merge(other : ColumnStats) : ColumnStats
        return other if empty?
        return self if other.empty?
        combine(other, 1_i64, 1_i64, assume_values: true)
      end

      # Merges `self` covering `rows` rows with `other` covering `other_rows` rows.
      #
      # Unlike `#merge(other)`, this recognises a side that has no bound because all its
      # rows are null or NaN.
      def merge(other : ColumnStats, rows : Int64, other_rows : Int64) : ColumnStats
        combine(other, rows, other_rows, assume_values: false)
      end

      private def combine(other : ColumnStats, rows : Int64, other_rows : Int64, *, assume_values : Bool) : ColumnStats
        ours = assume_values || has_values?(rows)
        theirs = assume_values || other.has_values?(other_rows)
        nulls, nulls_known = sum(@null_count, other.null_count)
        nans, nans_known = sum(@nan_count, other.nan_count)
        ColumnStats.new(
          null_count: nulls,
          null_count_known: nulls_known && @null_count_known && other.null_count_known?,
          nan_count: nans,
          nan_count_known: nans_known && @nan_count_known && other.nan_count_known?,
          min: outer_bound(@min, ours, other.min, theirs, -1),
          max: outer_bound(@max, ours, other.max, theirs, 1),
        )
      end

      # Whether some of `rows` rows may be neither null nor NaN.
      protected def has_values?(rows : Int64) : Bool
        @null_count < rows && @nan_count < rows - @null_count
      end

      # Returns the lower (`side` -1) or higher (1) of two bounds, or `nil` if one is missing
      # for a side that may have values.
      private def outer_bound(ours, ours_needed : Bool, theirs, theirs_needed : Bool, side : Int32) : Arrow::PredicateValue
        return ours_needed ? nil : theirs if ours.nil?
        return theirs_needed ? nil : ours if theirs.nil?
        order = Arrow::Predicate.compare_values(ours, theirs) || return nil
        order * side >= 0 ? ours : theirs
      end

      # Counts too large to add stay a valid lower bound.
      private def sum(a : Int64, b : Int64) : {Int64, Bool}
        a > Int64::MAX - b ? {Int64::MAX, false} : {a + b, true}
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
      #
      # A column that a non-empty side has no statistics for is left out, because
      # nothing is known about its values there.
      def merge(other : TableStats) : TableStats
        merged = Hash(String, ColumnStats).new(initial_capacity: Math.max(@columns.size, other.columns.size))
        @columns.each do |name, st|
          if ost = other.columns[name]?
            merged[name] = st.merge(ost, @row_count, other.row_count)
          elsif other.row_count == 0_i64
            merged[name] = st
          end
        end
        if @row_count == 0_i64
          other.columns.each do |name, ost|
            merged[name] = ost unless @columns.has_key?(name)
          end
        end
        if @row_count > Int64::MAX - Math.max(other.row_count, 0_i64)
          raise ArithmeticError.new("Row counts #{@row_count} and #{other.row_count} are too large to add")
        end
        TableStats.new(@row_count + other.row_count, merged)
      end
    end
  end
end
