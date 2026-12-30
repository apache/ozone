/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hdds.utils.db.managed;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.rocksdb.ColumnFamilyOptionsInterface;
import org.rocksdb.CompressionOptions;
import org.rocksdb.CompressionType;
import org.rocksdb.MutableColumnFamilyOptionsInterface;

/**
 * Compression of the SST files RocksDB writes, optionally different for the bottommost level.
 * Always set explicitly, because RocksDB's own default depends on its version.
 */
public final class RocksDBCompression {
  /** RocksDB's own default before 11.5. */
  public static final RocksDBCompression SNAPPY = parse("SNAPPY", "");

  private final Codec all;
  private final Codec bottommost;

  private RocksDBCompression(Codec all, Codec bottommost) {
    this.all = all;
    this.bottommost = bottommost;
  }

  /**
   * @param compression NONE, SNAPPY, LZ4, ZSTD or ZSTD:level
   * @param bottommostCompression likewise, or empty to use {@code compression} on the bottommost level too
   */
  public static RocksDBCompression parse(String compression, String bottommostCompression) {
    return new RocksDBCompression(new Codec(compression),
        bottommostCompression.isEmpty() ? null : new Codec(bottommostCompression));
  }

  public <T extends ColumnFamilyOptionsInterface<T> & MutableColumnFamilyOptionsInterface<T>> void applyTo(T options) {
    try (CompressionOptions compressionOptions = all.newOptions()) {
      options.setCompressionType(all.type).setCompressionOptions(compressionOptions);
    }
    if (bottommost != null) {
      try (CompressionOptions compressionOptions = bottommost.newOptions()) {
        options.setBottommostCompressionType(bottommost.type).setBottommostCompressionOptions(compressionOptions);
      }
    }
  }

  private static final class Codec {
    private static final Pattern FORMAT =
        Pattern.compile("(NONE|SNAPPY|LZ4|ZSTD)(?:(?<=ZSTD):([1-9]|1\\d|2[0-2]))?");

    private final CompressionType type;
    private final Integer level;

    private Codec(String value) {
      Matcher matcher = FORMAT.matcher(value);
      if (!matcher.matches()) {
        throw new IllegalArgumentException("Unsupported RocksDB compression '" + value
            + "', expected NONE, SNAPPY, LZ4, ZSTD or ZSTD:level with a level from 1 to 22");
      }
      // NONE is not a library name, which RocksDB maps to NO_COMPRESSION.
      type = CompressionType.getCompressionType(matcher.group(1).toLowerCase(Locale.ROOT));
      level = matcher.group(2) == null ? null : Integer.valueOf(matcher.group(2));
    }

    private CompressionOptions newOptions() {
      CompressionOptions options = new CompressionOptions().setEnabled(true);
      return level == null ? options : options.setLevel(level);
    }
  }
}
