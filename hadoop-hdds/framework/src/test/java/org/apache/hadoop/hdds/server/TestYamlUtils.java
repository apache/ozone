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

package org.apache.hadoop.hdds.server;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.file.Files;
import org.apache.ratis.util.AtomicFileOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

/**
 * Tests for {@link YamlUtils}.
 */
class TestYamlUtils {

  private static final Logger LOG = LoggerFactory.getLogger(TestYamlUtils.class);

  @TempDir
  private File tempDir;

  @Test
  void dumpRoundTrip() throws IOException {
    File file = new File(tempDir, "test.yaml");

    YamlUtils.dump(new Yaml(), "value", file, LOG);

    assertEquals("value\n", new String(Files.readAllBytes(file.toPath()), UTF_8));
    assertFalse(AtomicFileOutputStream.getTemporaryFile(file).exists());
  }

  @Test
  void failedDumpKeepsOriginal() throws IOException {
    File file = new File(tempDir, "test.yaml");
    YamlUtils.dump(new Yaml(), "original", file, LOG);

    UncheckedIOException failure = new UncheckedIOException(new IOException("No space left on device"));
    Yaml failing = new Yaml() {
      @Override
      public void dump(Object data, Writer output) {
        try {
          output.write("partial");
          output.flush();
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
        throw failure;
      }
    };

    assertSame(failure, assertThrows(UncheckedIOException.class, () -> YamlUtils.dump(failing, "new", file, LOG)));
    assertEquals("original\n", new String(Files.readAllBytes(file.toPath()), UTF_8));
    assertFalse(AtomicFileOutputStream.getTemporaryFile(file).exists());
  }
}
