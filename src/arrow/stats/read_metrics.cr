module Arrow
  module Stats
    # Thread-safe atomic scan and pruning telemetry shared across file and
    # table readers.
    #
    # ```
    # metrics = Arrow::Stats::ReadMetrics.new
    # metrics.record_files_total(4)
    # metrics.record_files_pruned(3)
    # metrics.record_files_read(1)
    # metrics.record_rows_read(250)
    # metrics.files_pruned # => 3_i64
    # ```
    class ReadMetrics
      @files_total = Atomic(Int64).new(0_i64)
      @files_pruned = Atomic(Int64).new(0_i64)
      @files_read = Atomic(Int64).new(0_i64)
      @row_groups_read = Atomic(Int64).new(0_i64)
      @row_groups_pruned = Atomic(Int64).new(0_i64)
      @stripes_read = Atomic(Int64).new(0_i64)
      @stripes_pruned = Atomic(Int64).new(0_i64)
      @bloom_pruned = Atomic(Int64).new(0_i64)
      @rows_read = Atomic(Int64).new(0_i64)
      @bytes_read = Atomic(Int64).new(0_i64)

      # Total candidate files considered during scan planning.
      def files_total : Int64
        @files_total.get(:relaxed)
      end

      # Number of files skipped via partition or file-level statistics pruning.
      def files_pruned : Int64
        @files_pruned.get(:relaxed)
      end

      # Number of files actually opened and read.
      def files_read : Int64
        @files_read.get(:relaxed)
      end

      # Number of Parquet row groups decoded.
      def row_groups_read : Int64
        @row_groups_read.get(:relaxed)
      end

      # Number of Parquet row groups skipped via min/max or Bloom pruning.
      def row_groups_pruned : Int64
        @row_groups_pruned.get(:relaxed)
      end

      # Number of ORC stripes decoded.
      def stripes_read : Int64
        @stripes_read.get(:relaxed)
      end

      # Number of ORC stripes skipped via stripe-level statistics pruning.
      def stripes_pruned : Int64
        @stripes_pruned.get(:relaxed)
      end

      # Number of chunks/row groups pruned specifically by Split-Block Bloom Filters.
      def bloom_pruned : Int64
        @bloom_pruned.get(:relaxed)
      end

      # Total rows emitted by the scan.
      def rows_read : Int64
        @rows_read.get(:relaxed)
      end

      # Total compressed or raw payload bytes read from storage.
      def bytes_read : Int64
        @bytes_read.get(:relaxed)
      end

      # Increments `#files_total` by `count`.
      def record_files_total(count : Int = 1) : Nil
        @files_total.add(count.to_i64, :relaxed)
      end

      # Alias for `#record_files_total`.
      def record_file_total(count : Int = 1) : Nil
        record_files_total(count)
      end

      # Increments `#files_pruned` by `count`.
      def record_files_pruned(count : Int = 1) : Nil
        @files_pruned.add(count.to_i64, :relaxed)
      end

      # Alias for `#record_files_pruned`.
      def record_file_pruned(count : Int = 1) : Nil
        record_files_pruned(count)
      end

      # Increments `#files_read` by `count`.
      def record_files_read(count : Int = 1) : Nil
        @files_read.add(count.to_i64, :relaxed)
      end

      # Alias for `#record_files_read`.
      def record_file_read(count : Int = 1) : Nil
        record_files_read(count)
      end

      # Increments `#row_groups_read` by `count`.
      def record_row_groups_read(count : Int = 1) : Nil
        @row_groups_read.add(count.to_i64, :relaxed)
      end

      # Alias for `#record_row_groups_read`.
      def record_row_group_read(count : Int = 1) : Nil
        record_row_groups_read(count)
      end

      # Increments `#row_groups_pruned` by `count`.
      def record_row_groups_pruned(count : Int = 1) : Nil
        @row_groups_pruned.add(count.to_i64, :relaxed)
      end

      # Alias for `#record_row_groups_pruned`.
      def record_row_group_pruned(count : Int = 1) : Nil
        record_row_groups_pruned(count)
      end

      # Increments `#stripes_read` by `count`.
      def record_stripes_read(count : Int = 1) : Nil
        @stripes_read.add(count.to_i64, :relaxed)
      end

      # Alias for `#record_stripes_read`.
      def record_stripe_read(count : Int = 1) : Nil
        record_stripes_read(count)
      end

      # Increments `#stripes_pruned` by `count`.
      def record_stripes_pruned(count : Int = 1) : Nil
        @stripes_pruned.add(count.to_i64, :relaxed)
      end

      # Alias for `#record_stripes_pruned`.
      def record_stripe_pruned(count : Int = 1) : Nil
        record_stripes_pruned(count)
      end

      # Increments `#bloom_pruned` by `count`.
      def record_bloom_pruned(count : Int = 1) : Nil
        @bloom_pruned.add(count.to_i64, :relaxed)
      end

      # Increments `#rows_read` by `count`.
      def record_rows_read(count : Int) : Nil
        @rows_read.add(count.to_i64, :relaxed)
      end

      # Increments `#bytes_read` by `count`.
      def record_bytes_read(count : Int) : Nil
        @bytes_read.add(count.to_i64, :relaxed)
      end

      # Atomically adds all counters from `other` into `self`.
      def merge(other : ReadMetrics) : Nil
        @files_total.add(other.files_total, :relaxed)
        @files_pruned.add(other.files_pruned, :relaxed)
        @files_read.add(other.files_read, :relaxed)
        @row_groups_read.add(other.row_groups_read, :relaxed)
        @row_groups_pruned.add(other.row_groups_pruned, :relaxed)
        @stripes_read.add(other.stripes_read, :relaxed)
        @stripes_pruned.add(other.stripes_pruned, :relaxed)
        @bloom_pruned.add(other.bloom_pruned, :relaxed)
        @rows_read.add(other.rows_read, :relaxed)
        @bytes_read.add(other.bytes_read, :relaxed)
      end

      # Resets all telemetry counters to zero.
      def reset : Nil
        @files_total.set(0_i64, :relaxed)
        @files_pruned.set(0_i64, :relaxed)
        @files_read.set(0_i64, :relaxed)
        @row_groups_read.set(0_i64, :relaxed)
        @row_groups_pruned.set(0_i64, :relaxed)
        @stripes_read.set(0_i64, :relaxed)
        @stripes_pruned.set(0_i64, :relaxed)
        @bloom_pruned.set(0_i64, :relaxed)
        @rows_read.set(0_i64, :relaxed)
        @bytes_read.set(0_i64, :relaxed)
      end

      def to_s(io : IO) : Nil
        io << "ReadMetrics(files_total=" << files_total
        io << ", files_pruned=" << files_pruned
        io << ", files_read=" << files_read
        io << ", row_groups_read=" << row_groups_read
        io << ", row_groups_pruned=" << row_groups_pruned
        io << ", stripes_read=" << stripes_read
        io << ", stripes_pruned=" << stripes_pruned
        io << ", bloom_pruned=" << bloom_pruned
        io << ", rows_read=" << rows_read
        io << ", bytes_read=" << bytes_read << ')'
      end
    end
  end
end
