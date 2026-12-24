module Arrow
  module Stats
    # Sound predicate evaluator over column statistics and partition values.
    #
    # Returning `true` guarantees zero rows in the file / row group / stripe /
    # zone can satisfy `pred`. Returning `false` means matching rows *may* exist.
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
        return false if min.nil? || max.nil?

        cmp_min = Arrow::Predicate.compare_values(min, target)
        cmp_max = Arrow::Predicate.compare_values(max, target)
        return false if cmp_min.nil? || cmp_max.nil?

        case op
        when .eq?  then cmp_min > 0 || cmp_max < 0
        when .neq? then cmp_min == 0 && cmp_max == 0
        when .lt?  then cmp_min >= 0
        when .lte? then cmp_min > 0
        when .gt?  then cmp_max <= 0
        when .gte? then cmp_max < 0
        else            false
        end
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
          return !stats.has_nulls?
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

        if pv = partition_values
          if pv.has_key?(column)
            raw = pv[column]
            return true if raw.nil?
            parsed = parse_partition_for_compare(raw, column, target, schema)
            if !parsed.nil? && can_prune_bounds?(op, target, parsed, parsed, null_count: 0_i64, row_count: 1_i64)
              return true
            end
          end
        end

        stats = columns[column]?
        return false unless stats
        return true if stats.all_null?(row_count)

        # Conservative under both IEEE 754 (NaN != x is true) and SQL total-order
        # NaN semantics (NaN > +inf): never prune !=, >, >= if any NaN is present.
        if stats.nan_count > 0_i64 && (op.neq? || op.gt? || op.gte?)
          return false
        end

        can_prune_bounds?(op, target, stats.min, stats.max, stats.null_count, row_count)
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
        if negated
          return false if values.nil? || values.empty?
          values.any? do |v|
            !v.nil? && can_prune_compare?(column, Arrow::PredicateOp::Neq, v, row_count, columns, partition_values, schema)
          end
        else
          return true if values.nil? || values.empty?
          values.all? do |v|
            # In SQL 3VL, `col = NULL` is never TRUE, so a NULL element in `IN (...)` can never match.
            v.nil? || can_prune_compare?(column, Arrow::PredicateOp::Eq, v, row_count, columns, partition_values, schema)
          end
        end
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

      private def parse_partition_for_compare(
        raw : String,
        column : String,
        target : Arrow::PredicateValue,
        schema : Arrow::Schema?,
      ) : Arrow::PredicateValue
        if sc = schema
          if idx = sc.index_of?(column)
            return Arrow::Predicate.parse_partition_value(raw, sc[idx].data_type)
          end
        end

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
