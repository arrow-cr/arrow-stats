module Arrow
  module Stats
    # Zero-allocation columnar statistics collector supporting all Arrow
    # primitive, boolean, view string/binary, decimal128, null, and constant
    # arrays while respecting `RecordBatch#selection`.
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
      def collect(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : TableStats
        total_rows = 0_i64
        cols = Hash(String, ColumnStats).new(initial_capacity: schema.size)
        schema.fields.each do |field|
          cols[field.name] = ColumnStats.new
        end

        batches.each do |batch|
          rows = batch.row_count
          next if rows == 0
          total_rows += rows.to_i64
          sel = batch.selection

          batch.schema.fields.each_with_index do |field, col_idx|
            next unless cols.has_key?(field.name)
            st = collect_column(batch[col_idx], sel)
            cols[field.name] = cols[field.name].merge(st)
          end
        end

        TableStats.new(total_rows, cols)
      end

      # Collects `ColumnStats` for a single `Arrow::ColumnArray` (optionally
      # filtered by a `SelectionVector`) using zero-allocation raw pointer loops.
      def collect_column(col : Arrow::ColumnArray, selection : Arrow::SelectionVector? = nil) : ColumnStats
        rows = selection ? selection.length : col.length
        return ColumnStats.new if rows == 0

        case col
        when Arrow::NullColumnArray
          ColumnStats.new(null_count: rows.to_i64)
        when Arrow::ConstantArray
          if col.value.null?(0)
            ColumnStats.new(null_count: rows.to_i64)
          else
            single = collect_column(col.value)
            nans = single.nan_count > 0_i64 ? rows.to_i64 : 0_i64
            ColumnStats.new(null_count: 0_i64, min: single.min, max: single.max, nan_count: nans)
          end
        when Arrow::Int8Array
          scan_ordered_primitive(col, rows, selection)
        when Arrow::Int16Array
          scan_ordered_primitive(col, rows, selection)
        when Arrow::Int32Array
          scan_ordered_primitive(col, rows, selection)
        when Arrow::Int64Array
          scan_ordered_primitive(col, rows, selection)
        when Arrow::UInt8Array
          scan_ordered_primitive(col, rows, selection)
        when Arrow::UInt16Array
          scan_ordered_primitive(col, rows, selection)
        when Arrow::UInt32Array
          scan_ordered_primitive(col, rows, selection)
        when Arrow::UInt64Array
          scan_ordered_primitive(col, rows, selection)
        when Arrow::Float32Array
          scan_float_primitive(col, rows, selection)
        when Arrow::Float64Array
          scan_float_primitive(col, rows, selection)
        when Arrow::BooleanArray
          scan_boolean(col, rows, selection)
        when Arrow::Utf8ViewArray
          scan_utf8_view(col, rows, selection)
        when Arrow::BinaryViewArray
          scan_binary_view(col, rows, selection)
        when Arrow::Decimal128Array
          scan_decimal128(col, rows, selection)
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

      private def scan_ordered_primitive(col : Arrow::PrimitiveArray(T), rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats forall T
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
        mn = ptr[0]
        mx = ptr[0]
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
      end

      private def scan_float_primitive(col : Arrow::PrimitiveArray(T), rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats forall T
        ptr = col.values_ptr
        has_nulls = !col.validity.nil? && col.null_count > 0
        has_v = false
        mn = ptr[0]
        mx = ptr[0]
        nc = 0_i64
        nans = 0_i64

        if sel.nil? && !has_nulls
          i = 0
          while i < rows
            v = ptr[i]
            if v.nan?
              nans &+= 1_i64
            elsif !has_v
              mn = v
              mx = v
              has_v = true
            elsif v < mn
              mn = v
            elsif v > mx
              mx = v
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
              v = ptr[pi]
              if v.nan?
                nans &+= 1_i64
              elsif !has_v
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
        end

        if has_v
          ColumnStats.new(null_count: nc, min: mn, max: mx, nan_count: nans)
        else
          ColumnStats.new(null_count: nc, nan_count: nans)
        end
      end

      private def scan_boolean(col : Arrow::BooleanArray, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        has_nulls = !col.validity.nil? && col.null_count > 0
        if sel.nil? && !has_nulls
          tc = col.true_count
          has_t = tc > 0
          has_f = tc < rows
          return ColumnStats.new(
            null_count: 0_i64,
            min: !has_f,
            max: has_t,
          )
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
      end

      private def scan_fallback_nulls(col : Arrow::ColumnArray, rows : Int32, sel : Arrow::SelectionVector?) : ColumnStats
        has_nulls = !col.validity.nil? && col.null_count > 0
        return ColumnStats.new unless has_nulls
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
