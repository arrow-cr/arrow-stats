require "./sbbf"

module Arrow
  module Stats
    struct SplitBlockBloomFilter
      # Returns `false` only if no value of a `data_type` column whose values were inserted
      # by `#insert_column` equals the literal `value`, as compared by a `Predicate`.
      #
      # The literal may be anything a predicate takes: text for dates and times, text and
      # integers for decimals, or a number of another width than the column's. A literal that
      # does not compare with the type, and any for a type that is not hashed, gives `true`.
      #
      # ```
      # pool = Arrow::MemoryPool.new
      # type = Arrow::DataType.decimal32(9, 2)
      # column = Arrow::Int32Array.from_values([1250], pool, type)
      # filter = Arrow::Stats::SplitBlockBloomFilter.for_expected_ndv(1_i64)
      # filter.insert_column(column)
      # filter.might_contain?("12.5", type) # => true
      # filter.might_contain?(1250, type)   # => false
      # column.release
      # ```
      def might_contain?(value : Arrow::PredicateValue, data_type : Arrow::DataType) : Bool
        return false if value.nil?
        if literal = Arrow::Predicate::Literal.convert?(value, data_type)
          return true unless literal.exact?
          value = literal.value
        end

        case data_type.kind
        when .int8?, .int16?, .int32?, .date32?, .time32?
          number = whole_number(value)
          number.is_a?(Bool) ? number : in_range?(number, Int32) && might_contain_i32?(number.to_i32)
        when .int64?, .date64?, .time64?, .timestamp?, .duration?
          number = whole_number(value)
          number.is_a?(Bool) ? number : in_range?(number, Int64) && might_contain_i64?(number.to_i64)
        when .uint8?, .uint16?, .uint32?
          number = whole_number(value)
          number.is_a?(Bool) ? number : in_range?(number, UInt32) && might_contain_u32?(number.to_u32)
        when .uint64?
          number = whole_number(value)
          number.is_a?(Bool) ? number : in_range?(number, UInt64) && might_contain_u64?(number.to_u64)
        when .decimal32?
          !value.is_a?(Int128) || (in_range?(value, Int32) && might_contain_i32?(value.to_i32))
        when .decimal64?
          !value.is_a?(Int128) || (in_range?(value, Int64) && might_contain_i64?(value.to_i64))
        when .float16?
          !value.is_a?(Number) || might_contain?(Arrow::Float16.new(value))
        when .float32?
          !value.is_a?(Number) || might_contain?(value.to_f32!)
        when .float64?
          !value.is_a?(Number) || might_contain?(value.to_f64)
        when .utf8_view?, .binary_view?, .fixed_size_binary?
          !value.is_a?(String | Bytes) || might_contain_hash?(Hasher.hash_slice(value.to_slice))
        when .boolean?
          !value.is_a?(Bool) || might_contain?(value)
        when .dictionary?
          might_contain?(value, data_type.dict_value_type)
        when .run_end_encoded?
          might_contain?(value, data_type.run_value_type)
        else
          true
        end
      end

      # The integer that `value` equals, `false` if there is none, or `true` if `value` is no
      # number or `NaN`.
      private def whole_number(value : Arrow::PredicateValue) : Int128 | Bool
        case value
        when Int then value.to_i128
        when Float
          return true if value.nan?
          # Beyond all column types.
          return false if value.abs > UInt64::MAX || value != value.trunc
          value.to_i128
        else
          true
        end
      end

      private def in_range?(value : Int128, type : T.class) : Bool forall T
        T::MIN <= value <= T::MAX
      end
    end
  end
end
