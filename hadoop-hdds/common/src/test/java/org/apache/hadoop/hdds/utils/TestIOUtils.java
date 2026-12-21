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

import static org.junit.jupiter.api.Assertions.assertEquals;

import static org.junit.jupiter.api.Assertions.assertFalse;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayOutputStream;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import java.io.File;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import org.apache.ratis.util.AtomicFileOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link IOUtils}.
 */
class TestIOUtils {

  @TempDir
  private File tempDir;

  @Test
  void closeQuietlyNull() {
    ByteArrayOutputStream out = null;
    IOUtils.closeQuietly(out);
  }

  @Test
  void closeAndSuppress() {
    IOException failure = new IOException("original");
    RuntimeException closeFailure = new RuntimeException("close");

    IOUtils.closeAndSuppress(failure,
        () -> {
          throw closeFailure;
        },
        null);

    assertSame(closeFailure, failure.getSuppressed()[0]);
  }

  @Test
  void closeAndSuppressSingleClosesResource() {
    IOException failure = new IOException("original");
    AtomicInteger closed = new AtomicInteger();

    IOUtils.closeAndSuppress(closed::incrementAndGet, failure);

    assertEquals(1, closed.get());
    assertEquals(0, failure.getSuppressed().length);
  }

  @Test
  void closeAndSuppressSingleAddsCloseFailureAsSuppressed() {
    IOException failure = new IOException("original");
    RuntimeException closeFailure = new RuntimeException("close");

    IOUtils.closeAndSuppress(() -> {
      throw closeFailure;
    }, failure);

    assertEquals(1, failure.getSuppressed().length);
    assertSame(closeFailure, failure.getSuppressed()[0]);
  }

  @Test
  void closeAndSuppressSingleIgnoresNullAndSelf() {
    IOException failure = new IOException("original");
    IOUtils.closeAndSuppress((AutoCloseable) null, failure);
    IOUtils.closeAndSuppress(() -> {
      throw failure;
    }, failure);
    assertEquals(0, failure.getSuppressed().length);
    assertThrows(NullPointerException.class,
        () -> IOUtils.closeAndSuppress(() -> { }, null));
  }

  @Test
  void writePropertiesToFileRoundTrip() throws IOException {
    File file = new File(tempDir, "VERSION");
    Properties properties = new Properties();
    properties.setProperty("clusterID", "CID-1");

    IOUtils.writePropertiesToFile(file, properties);

    assertEquals(properties, IOUtils.readPropertiesFromFile(file));
    assertFalse(AtomicFileOutputStream.getTemporaryFile(file).exists());
  }

  @Test
  void failedWritePropertiesToFileKeepsOriginal() throws IOException {
    File file = new File(tempDir, "VERSION");
    Properties original = new Properties();
    original.setProperty("clusterID", "CID-1");
    IOUtils.writePropertiesToFile(file, original);

    IOException failure = new IOException("No space left on device");
    Properties failing = new Properties() {
      @Override
      public void store(OutputStream out, String comments) throws IOException {
        out.write("clusterID=".getBytes(StandardCharsets.UTF_8));
        throw failure;
      }
    };

    assertSame(failure, assertThrows(IOException.class, () -> IOUtils.writePropertiesToFile(file, failing)));
    assertEquals(original, IOUtils.readPropertiesFromFile(file));
    assertFalse(AtomicFileOutputStream.getTemporaryFile(file).exists());
  }
}
