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

package org.apache.hadoop.hdds.utils;

import jakarta.annotation.Nonnull;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.Collection;
import java.util.Objects;
import java.util.Properties;
import org.apache.ratis.util.AtomicFileOutputStream;
import org.apache.ratis.util.Preconditions;
import org.slf4j.Logger;

/**
 * Static helper utilities for IO / Closable classes.
 */
public final class IOUtils {

  private IOUtils() {
  }

  /**
   * Close the Closeable objects and <b>ignore</b> any {@link Throwable} or
   * null pointers. Must only be used for cleanup in exception handlers.
   *
   * @param logger     the log to record problems to at debug level. Can be
   *                   null.
   * @param closeables the objects to close
   */
  public static void cleanupWithLogger(Logger logger, AutoCloseable... closeables) {
    if (closeables == null) {
      return;
    }
    for (AutoCloseable c : closeables) {
      if (c != null) {
        try {
          c.close();
        } catch (Throwable e) {
          if (logger != null) {
            logger.debug("Exception in closing {}", c, e);
          }
        }
      }
    }
  }

  /**
   * Close each argument, catching exceptions and logging them as error.
   */
  public static void close(Logger logger, AutoCloseable... closeables) {
    close(logger, Arrays.asList(closeables));
  }

  /**
   * Close each argument, catching exceptions and logging them as error.
   */
  public static void close(Logger logger,
      Collection<? extends AutoCloseable> closeables) {
    if (closeables == null) {
      return;
    }
    for (AutoCloseable c : closeables) {
      if (c != null) {
        try {
          c.close();
        } catch (Exception e) {
          if (logger != null) {
            logger.error("Exception in closing {}", c, e);
          }
        }
      }
    }
  }

  /**
   * Close each argument, swallowing exceptions.
   */
  public static void closeQuietly(AutoCloseable... closeables) {
    close(null, closeables);
  }

  /**
   * Close each argument, swallowing exceptions.
   */
  public static void closeQuietly(Collection<? extends AutoCloseable> closeables) {
    close(null, closeables);
  }

  /**
   * Close each argument and add any thrown {@link Throwable} to the original
   * failure as suppressed.
   */
  public static void closeAndSuppress(Throwable failure,
      AutoCloseable... closeables) {
    if (closeables == null) {
      return;
    }
    for (AutoCloseable c : closeables) {
      closeAndSuppress(c, failure);
    }
  }

  /**
   * Close the given resource. If closing throws, the exception is added to
   * {@code failure} as suppressed instead of being propagated.
   * This is intended for cleanup on an exception path, where the original
   * failure must not be masked.
   *
   * @param closeable the resource to close, may be null.
   * @param failure the original failure, must not be null.
   */
  public static void closeAndSuppress(AutoCloseable closeable,
      Throwable failure) {
    Objects.requireNonNull(failure, "failure == null");
    if (closeable == null) {
      return;
    }
    try {
      closeable.close();
    } catch (Throwable t) {
      if (failure != t) {
        failure.addSuppressed(t);
      }
    }
  }

  /** Write {@code properties} to the file at {@code path}, truncating any existing content. */
  public static void writePropertiesToFile(File file, Properties properties) throws IOException {
    final AtomicFileOutputStream out = new AtomicFileOutputStream(file);
    try {
      properties.store(out, null);
    } catch (Throwable t) {
      out.abort();
      throw t;
    }
    out.close();
  }

  /** Read {@link Properties} from the file at {@code path}. */
  public static @Nonnull Properties readPropertiesFromFile(File file) throws IOException {
    Properties props = new Properties();
    try (InputStream in = Files.newInputStream(file.toPath())) {
      props.load(in);
    }
    return props;
  }

  /**
   * Get the INode for file.
   *
   * @param file File whose INode is to be retrieved.
   * @return INode for file.
   */
  public static Object getINode(Path file) throws IOException {
    return Files.readAttributes(file, BasicFileAttributes.class).fileKey();
  }

  /** Round the given required size up to the next multiple of the given chunk size. */
  public static long roundUp(long requiredSize, int chunkSize) {
    final long n = (requiredSize - 1) / chunkSize;
    final long rounded = (n + 1) * chunkSize;
    Preconditions.assertTrue(rounded >= requiredSize);
    Preconditions.assertTrue(rounded - chunkSize < requiredSize);
    return rounded;
  }
}
