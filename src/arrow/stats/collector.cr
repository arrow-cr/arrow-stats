module Arrow
  module Stats
    # Columnar statistics collector for all Arrow types, which honours
    # `RecordBatch#selection` and does not allocate per row.
    #
    # Bounds are given as a `Predicate` compares them: those of decimals of any width as
    # unscaled `Int128`, of dates, times and timestamps in the units of the column, and of
    # `Float16` as `Float32`. A `Decimal256` bound beyond an `Int128` is widened to the limit
    # of that, or left unknown where there is none. Dictionary and run-end encoded columns
    # are described like the values they stand for. Lists, structs, maps, unions and
    # intervals have no order and so only a null count.
    #
    # ```
    # pool = Arrow::MemoryPool.new
    # col = Arrow::Int64Array.from_nullable([10_i64, nil, 42_i64], pool: pool)
    # stats = Arrow::Stats::Collector.collect_column(col)
    # stats.min        # => 10_i64
    # stats.max        # => 42_i64
    # stats.null_count # => 1_i64
    # col.release
    # ```
    module Collector
      extend self

      # Collects merged `TableStats` across `batches` aligned to `schema`.
      #
      # Where a batch holds dates, times, timestamps or decimals in another unit or scale
      # than `schema`, their bounds are not comparable and left unknown.
      #
      # Every batch must hold every column of `schema`: rows of a batch without a
      # column are counted in `row_count` but not as nulls of that column. Where a
      # name repeats, the first column of that name is used.
      #
      # With `distinct_counts: true`, also estimates each `ColumnStats#distinct_count` with
      # a `DistinctSketch`, which takes a few times longer than the rest.
      def collect(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        *,
        distinct_counts : Bool = false,
      ) : TableStats
        sketches = {} of String => DistinctSketch
        uncounted = Set(String).new
        total_rows = 0_i64
        cols = Hash(String, ColumnStats).new(initial_capacity: schema.size)
        schema.fields.each do |field|
          cols[field.name] = ColumnStats.new
        end

        batches.each do |batch|
          rows = batch.row_count
          next if rows == 0
          sel = batch.selection

          batch.schema.fields.each_with_index do |field, col_idx|
            next unless acc = cols[field.name]?
            next unless batch.schema.index_of?(field.name) == col_idx
            st = collect_column(batch[col_idx], sel)
            wanted = schema.field(field.name).data_type
            comparable = same_units?(batch[col_idx].data_type, wanted)
            st = st.without_bounds unless comparable
            cols[field.name] = acc.merge(st, total_rows, rows.to_i64)
            uncounted << field.name unless comparable
            if distinct_counts && comparable
              sketch = sketches[field.name] ||= DistinctSketch.new
              sketch.insert_column(batch[col_idx], sel)
            end
          end
          total_rows += rows.to_i64
        end

        sketches.each do |name, sketch|
          cols[name] = cols[name].with_distinct_count(sketch.distinct_count) unless uncounted.includes?(name)
        end
        TableStats.new(total_rows, cols)
      end

      # Whether equal numbers in columns of these types mean equal values.
      private def same_units?(a : Arrow::DataType, b : Arrow::DataType) : Bool
        a, b = plain(a), plain(b)
        return a.decimal? == b.decimal? && a.scale == b.scale if a.decimal? || b.decimal?
        return true unless a.temporal? || b.temporal?
        a.kind == b.kind && a.time_unit == b.time_unit
      end

      private def plain(type : Arrow::DataType) : Arrow::DataType
        case type.kind
        when .dictionary?      then plain(type.dict_value_type)
        when .run_end_encoded? then plain(type.run_value_type)
        else                        type
        end
      end

      # Collects `ColumnStats` for a single `Arrow::ColumnArray` (optionally
      # filtered by a `SelectionVector`).
      def collect_column(col : Arrow::ColumnArray, selection : Arrow::SelectionVector? = nil) : ColumnStats
        rows = selection ? selection.length : col.length
        return ColumnStats.new if rows == 0

        case col
        when Arrow::NullColumnArray
          ColumnStats.new(null_count: rows.to_i64)
        when Arrow::ConstantArray
          single = collect_column(col.value)
          if single.has_nulls?
            ColumnStats.new(null_count: rows.to_i64)
          else
            nans = single.nan_count > 0_i64 ? rows.to_i64 : 0_i64
            ColumnStats.new(null_count: 0_i64, min: single.min, max: single.max, nan_count: nans)
          end
        when Arrow::Int8Array
          scan_primitive(col, rows, selection)
        when Arrow::Int16Array
          scan_primitive(col, rows, selection)
        when Arrow::Int32Array
          unscaled(scan_primitive(col, rows, selection), col.data_type)
        when Arrow::Int64Array
          unscaled(scan_primitive(col, rows, selection), col.data_type)
        when Arrow::UInt8Array
          scan_primitive(col, rows, selection)
        when Arrow::UInt16Array
          scan_primitive(col, rows, selection)
        when Arrow::UInt32Array
          scan_primitive(col, rows, selection)
        when Arrow::UInt64Array
          scan_primitive(col, rows, selection)
        when Arrow::Float32Array
          scan_primitive(col, rows, selection)
        when Arrow::Float64Array
          scan_primitive(col, rows, selection)
        when Arrow::BooleanArray
          scan_boolean(col, rows, selection)
        when Arrow::Utf8ViewArray
          scan_utf8_view(col, rows, selection)
        when Arrow::BinaryViewArray
          scan_binary_view(col, rows, selection)
        when Arrow::Decimal128Array
          scan_decimal128(col, rows, selection)
        when Arrow::DictionaryArray
          scan_dictionary(col, rows, selection)
        when Arrow::RunEndEncodedArray
          scan_run_end_encoded(col, rows, selection)
        when Arrow::Float16Array
          scan_float16(col, rows, selection)
        when Arrow::Int256Array
          scan_int256(col, rows, selection)
        when Arrow::FixedSizeBinaryArray
          scan_fixed_size_binary(col, rows, selection)
        else
          scan_fallback_nulls(col, rows, selection)
        end
      end

      @[AlwaysInline]
      private def compare_raw_bytes(p1 : Pointer(UInt8), l1 : Int32, p2 : Pointer(UInt8), l2 : Int32) : Int32
        min_len = l1 < l2 ? l1 : l2
        if min_len > 0
          b1 = p1[0]
          b2 = p2[0]
          return b1.to_i32 - b2.to_i32 if b1 != b2
          if min_len > 1
            c = Arrow::AlignedLibC.memcmp((p1 + 1).as(Void*), (p2 + 1).as(Void*), (min_len - 1).to_u64)
            return c if c != 0
          end
        end
        l1 <=> l2
      end

      # Rows handled at a time where some may be null or left out.
      private CHUNK = 64

      private def scan_primitive(col : Arrow::PrimitiveArray(T), rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats forall T
        values = col.values_ptr
        validity = col.validity if col.null_count > 0
        extremes = {% if T < Float %} FloatExtremes(T).new {% else %} IntegerExtremes(T).new {% end %}
        nulls = fillers = 0_i64

        if sel || validity
          chunk = uninitialized StaticArray(T, CHUNK)
          start = 0
          while start < rows
            count = Math.min(CHUNK, rows &- start)
            if sel
              # Gathers the selected values, then treats them like any others.
              valid = 0_u64
              count.times do |i|
                row = sel[start &+ i].to_i32
                chunk.to_unsafe[i] = values[row]
                valid |= (validity && validity.null?(row) ? 0_u64 : 1_u64) << i
              end
              source = chunk.to_unsafe
            elsif validity
              valid = valid_rows(validity, start, count)
              source = values + start
            else
              break
            end

            missing = count &- valid.popcount.to_i32
            if missing == count
              nulls &+= count
            elsif missing == 0
              extremes.add(source, count)
            else
              nulls &+= missing
              fillers &+= missing
              filler = typeof(extremes).filler(source, valid.trailing_zeros_count.to_i32)
              i = 0
              while i < count
                value = source[i] # Even for nulls: without a branch LLVM can vectorize this.
                chunk.to_unsafe[i] = valid.unsafe_shr(i) & 1 == 1 ? value : filler
                i &+= 1
              end
              extremes.add(chunk.to_unsafe, count)
            end
            start &+= count
          end
        else
          extremes.add(values, rows)
        end
        nans = {{ T < Float ? "extremes.nan_count &- fillers".id : "0_i64".id }}
        return ColumnStats.new(null_count: nulls, nan_count: nans) if nulls + nans == rows
        ColumnStats.new(null_count: nulls, min: extremes.min, max: extremes.max, nan_count: nans)
      ensure
        Arrow.keep_alive(col)
      end

      # `Decimal32` and `Decimal64` columns are stored as plain integers.
      @[AlwaysInline]
      private def unscaled(stats : ColumnStats, type : Arrow::DataType) : ColumnStats
        return stats unless type.decimal?
        min, max = stats.min, stats.max
        ColumnStats.new(
          null_count: stats.null_count,
          min: min.is_a?(Int32 | Int64) ? min.to_i128 : nil,
          max: max.is_a?(Int32 | Int64) ? max.to_i128 : nil,
        )
      end

      private def scan_float16(col : Arrow::Float16Array, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        values = col.values_ptr
        extremes = FloatExtremes(Float32).new
        chunk = uninitialized StaticArray(Float32, CHUNK)
        nulls = 0_i64
        filled = 0
        each_row(rows, sel) do |row|
          if col.null?(row)
            nulls &+= 1
            next
          end
          chunk.to_unsafe[filled] = values[row].to_f32
          filled &+= 1
          if filled == CHUNK
            extremes.add(chunk.to_unsafe, CHUNK)
            filled = 0
          end
        end
        extremes.add(chunk.to_unsafe, filled)
        nans = extremes.nan_count
        return ColumnStats.new(null_count: nulls, nan_count: nans) if nulls + nans == rows
        ColumnStats.new(null_count: nulls, min: extremes.min, max: extremes.max, nan_count: nans)
      ensure
        Arrow.keep_alive(col)
      end

      private def scan_int256(col : Arrow::Int256Array, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        values = col.values_ptr
        nulls = 0_i64
        min = max = nil.as(Arrow::Int256?)
        each_row(rows, sel) do |row|
          if col.null?(row)
            nulls &+= 1
            next
          end
          value = values[row]
          min = value if min.nil? || value < min
          max = value if max.nil? || value > max
        end
        return ColumnStats.new(null_count: nulls) unless min && max
        ColumnStats.new(null_count: nulls, min: bound(min, lower: true), max: bound(max, lower: false))
      ensure
        Arrow.keep_alive(col)
      end

      # The nearest `Int128` that still bounds `value` from below or above, if there is one.
      private def bound(value : Arrow::Int256, *, lower : Bool) : Int128?
        limits = {Arrow::Int256.new(Int128::MIN), Arrow::Int256.new(Int128::MAX)}
        return lower ? nil : Int128::MIN if value < limits[0]
        return lower ? Int128::MAX : nil if value > limits[1]
        value.to_i128!
      end

      private def scan_fixed_size_binary(col : Arrow::FixedSizeBinaryArray, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        nulls = 0_i64
        min = max = nil.as(Bytes?)
        each_row(rows, sel) do |row|
          if col.null?(row)
            nulls &+= 1
            next
          end
          value = col.raw_bytes(row)
          min = value if min.nil? || value < min
          max = value if max.nil? || value > max
        end
        ColumnStats.new(null_count: nulls, min: min.try(&.dup), max: max.try(&.dup))
      ensure
        Arrow.keep_alive(col)
      end

      @[AlwaysInline]
      private def each_row(rows : Int32, sel : Arrow::SelectionVector?, & : Int32 ->) : Nil
        i = 0
        while i < rows
          yield sel ? sel[i].to_i32 : i
          i &+= 1
        end
      end

      # Bit `i` tells whether row `start + i` is not null.
      @[AlwaysInline]
      private def valid_rows(validity : Arrow::ValidityBitmap, start : Int32, count : Int32) : UInt64
        buffer = validity.buffer
        word = Arrow::ValidityBitmap.read_word_at(buffer.data_ptr, buffer.byte_length, validity.bit_offset.to_i64 + start)
        count == CHUNK ? word : word & ((1_u64 << count) &- 1)
      ensure
        Arrow.keep_alive(validity)
      end

      private def scan_boolean(col : Arrow::BooleanArray, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        has_nulls = !col.validity.nil? && col.null_count > 0
        if sel.nil?
          nulls = has_nulls ? col.null_count : 0
          return ColumnStats.new(null_count: nulls.to_i64) if nulls == rows
          tc = col.true_count
          return ColumnStats.new(null_count: nulls.to_i64, min: tc == rows - nulls, max: tc > 0)
        end

        has_t = false
        has_f = false
        nc = 0_i64
        i = 0
        while i < rows
          pi = sel ? sel[i].to_i32 : i
          if has_nulls && col.null?(pi)
            nc &+= 1_i64
          elsif col.raw_value(pi)
            has_t = true
          else
            has_f = true
          end
          i &+= 1
        end

        if has_f || has_t
          ColumnStats.new(null_count: nc, min: !has_f, max: has_t)
        else
          ColumnStats.new(null_count: nc)
        end
      end

      private def scan_utf8_view(col : Arrow::Utf8ViewArray, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        has_v, min_ptr, min_len, max_ptr, max_len, nc = scan_view_bytes(
          col,
          col.views_ptr,
          col.data_buffers,
          rows,
          sel,
        )
        if has_v
          min_s = String.new(Bytes.new(min_ptr, min_len))
          max_s = (max_ptr == min_ptr && max_len == min_len) ? min_s : String.new(Bytes.new(max_ptr, max_len))
          ColumnStats.new(null_count: nc, min: min_s, max: max_s)
        else
          ColumnStats.new(null_count: nc)
        end
      ensure
        Arrow.keep_alive(col)
      end

      private def scan_binary_view(col : Arrow::BinaryViewArray, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        has_v, min_ptr, min_len, max_ptr, max_len, nc = scan_view_bytes(
          col,
          col.views_ptr,
          col.data_buffers,
          rows,
          sel,
        )
        if has_v
          min_b = Bytes.new(min_ptr, min_len).dup
          max_b = (max_ptr == min_ptr && max_len == min_len) ? min_b : Bytes.new(max_ptr, max_len).dup
          ColumnStats.new(null_count: nc, min: min_b, max: max_b)
        else
          ColumnStats.new(null_count: nc)
        end
      ensure
        Arrow.keep_alive(col)
      end

      private def scan_view_bytes(
        col : Arrow::ColumnArray,
        vptr : Pointer(Arrow::StringView),
        data_buffers : Array(Arrow::AlignedBuffer),
        rows : Int32,
        sel : Arrow::SelectionVector?,
      ) : {Bool, Pointer(UInt8), Int32, Pointer(UInt8), Int32, Int64}
        has_nulls = !col.validity.nil? && col.null_count > 0
        dbufs = data_buffers.to_unsafe
        has_v = false
        min_ptr = Pointer(UInt8).null
        min_len = 0
        max_ptr = Pointer(UInt8).null
        max_len = 0
        nc = 0_i64

        if sel.nil? && !has_nulls
          i = 0
          while i < rows
            vp = vptr + i
            slen = vp.value.length
            src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                    vp.as(Pointer(UInt8)) + 4
                  else
                    dbufs[vp.value.buffer_index].data_ptr + vp.value.buffer_offset
                  end
            if !has_v
              min_ptr = src
              min_len = slen
              max_ptr = src
              max_len = slen
              has_v = true
            elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
              min_ptr = src
              min_len = slen
            elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
              max_ptr = src
              max_len = slen
            end
            i &+= 1
          end
        else
          i = 0
          while i < rows
            pi = sel ? sel[i].to_i32 : i
            if has_nulls && col.null?(pi)
              nc &+= 1_i64
            else
              vp = vptr + pi
              slen = vp.value.length
              src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                      vp.as(Pointer(UInt8)) + 4
                    else
                      dbufs[vp.value.buffer_index].data_ptr + vp.value.buffer_offset
                    end
              if !has_v
                min_ptr = src
                min_len = slen
                max_ptr = src
                max_len = slen
                has_v = true
              elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                min_ptr = src
                min_len = slen
              elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                max_ptr = src
                max_len = slen
              end
            end
            i &+= 1
          end
        end

        {has_v, min_ptr, min_len, max_ptr, max_len, nc}
      end

      private def scan_decimal128(col : Arrow::Decimal128Array, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        ptr = col.values_ptr
        has_nulls = !col.validity.nil? && col.null_count > 0

        if sel.nil? && !has_nulls
          mn = ptr[0]
          mx = mn
          i = 1
          while i < rows
            v = ptr[i]
            if v < mn
              mn = v
            elsif v > mx
              mx = v
            end
            i &+= 1
          end
          return ColumnStats.new(null_count: 0_i64, min: mn, max: mx)
        end

        has_v = false
        mn = 0_i128
        mx = 0_i128
        nc = 0_i64
        i = 0
        while i < rows
          pi = sel ? sel[i].to_i32 : i
          if has_nulls && col.null?(pi)
            nc &+= 1_i64
          else
            v = ptr[pi]
            if !has_v
              mn = v
              mx = v
              has_v = true
            elsif v < mn
              mn = v
            elsif v > mx
              mx = v
            end
          end
          i &+= 1
        end

        if has_v
          ColumnStats.new(null_count: nc, min: mn, max: mx)
        else
          ColumnStats.new(null_count: nc)
        end
      ensure
        Arrow.keep_alive(col)
      end

      # Describes the values the rows refer to, not those the dictionary merely contains.
      # A row is null if its key is null or points at a null value.
      private def scan_dictionary(col : Arrow::DictionaryArray, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        values = col.values
        keys = col.keys.values_ptr
        validity = col.validity if col.null_count > 0
        uses = Pointer(Int32).malloc(values.length)
        i = 0
        while i < rows
          row = sel ? sel[i].to_i32 : i
          unless validity && validity.null?(row)
            key = keys[row]
            unless 0 <= key < values.length
              raise IndexOutOfBoundsError.new("Dictionary key #{key} at row #{row} out of bounds for dictionary size #{values.length}")
            end
            uses[key] &+= 1
          end
          i &+= 1
        end
        describe_used(values, uses, rows)
      ensure
        Arrow.keep_alive(col)
      end

      # Likewise for runs.
      private def scan_run_end_encoded(col : Arrow::RunEndEncodedArray, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        uses = Pointer(Int32).malloc(col.values.length)
        if sel
          each_row(rows, sel) { |row| uses[col.physical_index(row)] &+= 1 }
        else
          col.each_run { |_, count, run| uses[run] &+= count }
        end
        describe_used(col.values, uses, rows)
      end

      # Describes `rows` rows, `uses[i]` of which are the value at `i`; any others are null.
      private def describe_used(values : Arrow::ColumnArray, uses : Pointer(Int32), rows : Int32) : ColumnStats
        used = [] of UInt32
        present = 0_i64
        nans = 0_i64
        values.length.times do |entry|
          next if uses[entry] == 0 || Hasher.null_value?(values, entry)
          used << entry.to_u32
          present += uses[entry]
          nans += uses[entry] if nan?(values, entry)
        end
        nulls = rows - present
        return ColumnStats.new(null_count: nulls) if used.empty?

        entries = Arrow::SelectionVector.from_indices(used)
        begin
          bounds = collect_column(values, entries)
          ColumnStats.new(null_count: nulls, min: bounds.min, max: bounds.max, nan_count: nans)
        ensure
          entries.release
        end
      end

      private def nan?(values : Arrow::ColumnArray, row : Int32) : Bool
        case values
        when Arrow::Float32Array       then values.raw_value(row).nan?
        when Arrow::Float64Array       then values.raw_value(row).nan?
        when Arrow::Float16Array       then values.raw_value(row).nan?
        when Arrow::ConstantArray      then nan?(values.value, 0)
        when Arrow::DictionaryArray    then nan?(values.values, values.keys.raw_value(row))
        when Arrow::RunEndEncodedArray then nan?(values.values, values.physical_index(row))
        else                                false
        end
      end

      private def scan_fallback_nulls(col : Arrow::ColumnArray, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        return ColumnStats.new(null_count: 0_i64) if col.null_count == 0
        if sel.nil?
          ColumnStats.new(null_count: col.null_count.to_i64)
        else
          nc = 0_i64
          i = 0
          while i < rows
            nc &+= 1_i64 if col.null?(sel[i].to_i32)
            i &+= 1
          end
          ColumnStats.new(null_count: nc)
        end
      end
    end
  end
end
