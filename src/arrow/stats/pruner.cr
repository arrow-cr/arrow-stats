module Arrow
  module Stats
    # Sound predicate evaluator over column statistics and partition values.
    #
    # Returning `true` guarantees zero rows in the file / row group / stripe /
    # zone can satisfy `pred`. Returning `false` means matching rows *may* exist,
    # also because a bound, a null count or a NaN count is unknown. A single known bound
    # is used for what it tells.
    #
    # Given a schema, literals are converted as by `Predicate#normalize_for_schema`: text
    # compares with dates and times, and numbers with decimals, by value. A float compares
    # with a decimal after rounding, as query engines do, so that bounds next to it do not
    # prune. Without a schema, decimals only compare with unscaled `Int128` literals.
    #
    # ```
    # cols = {"age" => Arrow::Stats::ColumnStats.new(null_count: 0_i64, min: 18_i64, max: 65_i64)}
    # pred = Arrow::Predicate.gt("age", 70_i64)
    # Arrow::Stats::Pruner.can_prune?(pred, 100_i64, cols) # => true
    # ```
    module Pruner
      extend self

      # Evaluates a single `Arrow::Predicate` against `columns` and optional
      # `partition_values` + `schema`.
      def can_prune?(
        pred : Arrow::Predicate,
        row_count : Int64,
        columns : Hash(String, ColumnStats),
        partition_values : Hash(String, String?)? = nil,
        schema : Arrow::Schema? = nil,
      ) : Bool
        case pred.kind
        when .always_false?
          true
        when .is_null?
          can_prune_is_null?(pred.column, columns, partition_values)
        when .is_not_null?
          can_prune_is_not_null?(pred.column, row_count, columns, partition_values)
        when .compare?
          val = pred.value
          return false if val.nil?
          can_prune_compare?(pred.column, pred.op, val, row_count, columns, partition_values, schema)
        when .in_list?
          can_prune_in_list?(pred.column, pred.values, pred.negated?, row_count, columns, partition_values, schema)
        when .and?
          l = pred.left
          r = pred.right
          (l ? can_prune?(l, row_count, columns, partition_values, schema) : false) ||
            (r ? can_prune?(r, row_count, columns, partition_values, schema) : false)
        when .or?
          l = pred.left
          r = pred.right
          return false unless l && r
          can_prune?(l, row_count, columns, partition_values, schema) &&
            can_prune?(r, row_count, columns, partition_values, schema)
        when .not?
          inner = pred.left || return false
          can_prune_not?(inner, row_count, columns, partition_values, schema)
        else
          false
        end
      end

      # Evaluates a conjunction of predicates (`predicates[0] AND predicates[1] AND ...`).
      def can_prune_all?(
        predicates : Array(Arrow::Predicate),
        row_count : Int64,
        columns : Hash(String, ColumnStats),
        partition_values : Hash(String, String?)? = nil,
        schema : Arrow::Schema? = nil,
      ) : Bool
        return false if predicates.empty?
        predicates.any? { |p| can_prune?(p, row_count, columns, partition_values, schema) }
      end

      # Low-level sound bounds check for `col <op> target` given `[min, max]`.
      def can_prune_bounds?(
        op : Arrow::PredicateOp,
        target : Arrow::PredicateValue,
        min : Arrow::PredicateValue,
        max : Arrow::PredicateValue,
        null_count : Int64 = 0_i64,
        row_count : Int64 = 1_i64,
      ) : Bool
        return false if target.nil?
        return true if row_count > 0_i64 && null_count >= row_count
        # A writer that let a NaN into one bound cannot be trusted with the other.
        return false if nan?(min) || nan?(max)

        case op
        when .eq?  then order(min, target, -1) > 0 || order(max, target, 1) < 0
        when .neq? then order(min, target, -1) == 0 && order(max, target, 1) == 0
        when .lt?  then order(min, target, -1) >= 0
        when .lte? then order(min, target, -1) > 0
        when .gt?  then order(max, target, 1) <= 0
        when .gte? then order(max, target, 1) < 0
        else            false
        end
      end

      # How `bound` compares with `target`, or `unknown` if they do not.
      @[AlwaysInline]
      private def order(bound : Arrow::PredicateValue, target : Arrow::PredicateValue, unknown : Int32) : Int32
        Arrow::Predicate.compare_values(bound, target) || unknown
      end

      @[AlwaysInline]
      private def nan?(bound : Arrow::PredicateValue) : Bool
        bound.is_a?(Float32 | Float64) && bound.nan?
      end

      private def can_prune_is_null?(
        column : String,
        columns : Hash(String, ColumnStats),
        partition_values : Hash(String, String?)?,
      ) : Bool
        if pv = partition_values
          if pv.has_key?(column)
            return !pv[column].nil?
          end
        end
        if stats = columns[column]?
          return !stats.may_have_nulls?
        end
        false
      end

      private def can_prune_is_not_null?(
        column : String,
        row_count : Int64,
        columns : Hash(String, ColumnStats),
        partition_values : Hash(String, String?)?,
      ) : Bool
        if pv = partition_values
          if pv.has_key?(column)
            return pv[column].nil?
          end
        end
        if stats = columns[column]?
          return stats.all_null?(row_count)
        end
        false
      end

      # The data type of a column, prepared for comparisons with many literals.
      private struct ColumnType
        getter data_type : Arrow::DataType
        # Whether literals have another representation than the values.
        getter? converts : Bool
        # Scale of the values if they are unscaled decimals.
        getter scale : Int8?

        def initialize(@data_type)
          @converts = Arrow::Predicate::Literal.converts?(@data_type)
          @scale = @converts ? decimal_scale?(@data_type) : nil
        end

        private def decimal_scale?(type : Arrow::DataType) : Int8?
          case type.kind
          when .dictionary?      then decimal_scale?(type.dict_value_type)
          when .run_end_encoded? then decimal_scale?(type.run_value_type)
          else                        type.decimal? ? type.decimal_scale : nil
          end
        end
      end

      @[AlwaysInline]
      private def column_type(column : String, schema : Arrow::Schema?) : ColumnType?
        data_type_of(column, schema).try { |data_type| ColumnType.new(data_type) }
      end

      @[AlwaysInline]
      private def data_type_of(column : String, schema : Arrow::Schema?) : Arrow::DataType?
        schema.try { |known| Arrow::Predicate::ColumnPath.data_type?(column, known) }
      end

      # Returns the comparison to make with bounds of a `data_type` column instead of `op`
      # and `target`.
      @[AlwaysInline]
      private def convert(
        op : Arrow::PredicateOp,
        target : Arrow::PredicateValue,
        type : ColumnType?,
      ) : {Arrow::PredicateOp, Arrow::PredicateValue}
        return {op, target} unless type && type.converts?
        literal = Arrow::Predicate::Literal.convert?(target, type.data_type) || return {op, target}
        return {op, literal.value} if literal.exact? || op.eq?
        # No value equals a literal that lies between two, so `!=` never excludes anything.
        range = literal.range_op?(op)
        range ? {range, literal.value} : {op, target}
      end

      # As `#can_prune_bounds?` for a column that is not all null, given its type.
      @[AlwaysInline]
      private def bounds_exclude?(
        op : Arrow::PredicateOp,
        target : Arrow::PredicateValue,
        min : Arrow::PredicateValue,
        max : Arrow::PredicateValue,
        type : ColumnType?,
      ) : Bool
        if type.nil?
          # `Int128` bounds can only be taken for a decimal's.
          return false if !target.is_a?(Int128) && (min.is_a?(Int128) || max.is_a?(Int128))
        elsif !target.is_a?(Int128) && (scale = type.scale)
          return target.is_a?(Float32 | Float64) && decimals_exclude?(op, target.to_f64, min, max, scale)
        end
        can_prune_bounds?(op, target, min, max)
      end

      # Whether decimals from `min` to `max` stay clear of `target` even if both sides are
      # rounded to `Float64` before they are compared.
      private def decimals_exclude?(
        op : Arrow::PredicateOp,
        target : Float64,
        min : Arrow::PredicateValue,
        max : Arrow::PredicateValue,
        scale : Int8,
      ) : Bool
        above = min.is_a?(Int128) && target < decimal_to_f64(min, scale, -1)
        below = max.is_a?(Int128) && target > decimal_to_f64(max, scale, 1)
        case op
        in .eq?        then above || below
        in .neq?       then false
        in .lt?, .lte? then above
        in .gt?, .gte? then below
        end
      end

      # The value of an unscaled decimal, moved down (`side` -1) or up (1) by more than any
      # way to calculate it may be off.
      private def decimal_to_f64(unscaled : Int128, scale : Int8, side : Int32) : Float64
        value = unscaled.to_f64 / 10.0 ** scale
        value + side * value.abs * ROUNDING
      end

      private ROUNDING = 8 * Float64::EPSILON

      private def can_prune_compare?(
        column : String,
        op : Arrow::PredicateOp,
        target : Arrow::PredicateValue,
        row_count : Int64,
        columns : Hash(String, ColumnStats),
        partition_values : Hash(String, String?)?,
        schema : Arrow::Schema?,
      ) : Bool
        return false if target.nil?
        type = column_type(column, schema)
        op, target = convert(op, target, type)

        if partition_values && partition_values.has_key?(column)
          raw = partition_values[column] || return true
          value = type ? Arrow::Predicate.parse_partition_value(raw, type.data_type) : nil
          return true if partition_excludes?(op, target, raw, value, type)
        end

        stats = columns[column]? || return false
        stats_exclude?(op, target, stats, type, row_count)
      end

      # Whether `target` excludes the partition whose value reads `raw`, which is `value` if
      # the type of the column is known.
      private def partition_excludes?(
        op : Arrow::PredicateOp,
        target : Arrow::PredicateValue,
        raw : String,
        value : Arrow::PredicateValue,
        type : ColumnType?,
      ) : Bool
        return false if target.nil?
        if type.nil?
          value = parse_partition_like(raw, target)
          return can_prune_bounds?(op, target, value, value)
        end
        bounds_exclude?(op, target, value, value, type)
      end

      @[AlwaysInline]
      private def stats_exclude?(
        op : Arrow::PredicateOp,
        target : Arrow::PredicateValue,
        stats : ColumnStats,
        type : ColumnType?,
        row_count : Int64,
      ) : Bool
        return false if target.nil?
        return true if stats.all_null?(row_count)

        # NaN != x is true. Known NaNs also count as above everything else, as in SQL
        # engines that order them. Where NaNs are merely possible, that would leave no
        # float column to prune by > and >=, so IEEE 754 applies: NaN > x is false.
        return false if op.neq? && stats.may_have_nans?
        return false if stats.nan_count > 0_i64 && (op.gt? || op.gte?)

        bounds_exclude?(op, target, stats.min, stats.max, type)
      end

      private def can_prune_in_list?(
        column : String,
        values : Array(Arrow::PredicateValue)?,
        negated : Bool,
        row_count : Int64,
        columns : Hash(String, ColumnStats),
        partition_values : Hash(String, String?)?,
        schema : Arrow::Schema?,
      ) : Bool
        return !negated if values.nil? || values.empty?
        # Looked up once, however long the list.
        type = column_type(column, schema)
        stats = columns[column]?
        partitioned = partition_values.try(&.has_key?(column)) || false
        raw = partition_values.try(&.[column]?)
        partition = raw && type ? Arrow::Predicate.parse_partition_value(raw, type.data_type) : nil

        op = negated ? Arrow::PredicateOp::Neq : Arrow::PredicateOp::Eq
        # Whether each value can be compared with the bounds without further ado.
        direct = !partitioned && type && !type.converts? && stats && stats.nan_count == 0 &&
                 !stats.all_null?(row_count) && !(negated && stats.may_have_nans?)
        values.each do |value|
          # In SQL 3VL, `col = NULL` is never TRUE, so a NULL element in `IN (...)` can never match.
          next if value.nil?
          if direct && stats
            excluded = can_prune_bounds?(op, value, stats.min, stats.max)
          else
            _, value = convert(op, value, type)
            excluded = partitioned && (raw.nil? || partition_excludes?(op, value, raw, partition, type))
            excluded ||= stats ? stats_exclude?(op, value, stats, type, row_count) : false
          end
          # One excluded value decides `NOT IN`, one that may match decides `IN`.
          return negated if excluded == negated
        end
        !negated
      end

      private def can_prune_not?(
        inner : Arrow::Predicate,
        row_count : Int64,
        columns : Hash(String, ColumnStats),
        partition_values : Hash(String, String?)?,
        schema : Arrow::Schema?,
      ) : Bool
        case inner.kind
        when .always_false?
          false
        when .not?
          inner_left = inner.left || return false
          can_prune?(inner_left, row_count, columns, partition_values, schema)
        when .is_null?
          can_prune_is_not_null?(inner.column, row_count, columns, partition_values)
        when .is_not_null?
          can_prune_is_null?(inner.column, columns, partition_values)
        when .compare?
          val = inner.value
          return false if val.nil?
          # A NaN row fails every comparison but `!=`, and so satisfies its negation.
          if !inner.op.neq? && (stats = columns[inner.column]?) && stats.may_have_nans?
            return false
          end
          can_prune_compare?(inner.column, inner.op.negate, val, row_count, columns, partition_values, schema)
        when .in_list?
          can_prune_in_list?(inner.column, inner.values, !inner.negated?, row_count, columns, partition_values, schema)
        when .and?
          # NOT (a AND b) <=> (NOT a) OR (NOT b) -> prune iff BOTH prune
          l = inner.left
          r = inner.right
          return false unless l && r
          can_prune_not?(l, row_count, columns, partition_values, schema) &&
            can_prune_not?(r, row_count, columns, partition_values, schema)
        when .or?
          # NOT (a OR b) <=> (NOT a) AND (NOT b) -> prune if EITHER prunes
          l = inner.left
          r = inner.right
          (l ? can_prune_not?(l, row_count, columns, partition_values, schema) : false) ||
            (r ? can_prune_not?(r, row_count, columns, partition_values, schema) : false)
        else
          false
        end
      end

      # Parses a partition value of unknown type as that of `target`.
      private def parse_partition_like(raw : String, target : Arrow::PredicateValue) : Arrow::PredicateValue
        case target
        when String
          raw
        when Bytes
          raw.to_slice
        when Bool
          Arrow::Predicate.parse_partition_value(raw, Arrow::DataType.boolean)
        when Int8, Int16, Int32, Int64, Int128
          raw.to_i128?
        when UInt8, UInt16, UInt32, UInt64
          raw.to_u64?
        when Float32, Float64
          raw.to_f64?
        else
          nil
        end
      end
    end
  end
end
