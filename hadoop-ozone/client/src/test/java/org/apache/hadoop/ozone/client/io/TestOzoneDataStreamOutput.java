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

package org.apache.hadoop.ozone.client.io;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Instant;
import java.util.Optional;
import org.apache.hadoop.ozone.om.helpers.LifecycleExpirationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyCommitInfo;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link OzoneDataStreamOutput}.
 */
public class TestOzoneDataStreamOutput {

  /**
   * Fake KeyOutputStream returning a fixed commit info.
   * Uses the package-private KeyOutputStream() constructor.
   */
  private static class FakeKeyOutputStream extends KeyOutputStream {

    private final OmKeyCommitInfo commitInfo;

    FakeKeyOutputStream(OmKeyCommitInfo commitInfo) {
      super(); // VisibleForTesting constructor
      this.commitInfo = commitInfo;
    }

    @Override
    public Optional<OmKeyCommitInfo> getCommitInfo() {
      return Optional.of(commitInfo);
    }

    @Override
    public void flush() {
      // avoid KeyOutputStream.flush() using null semaphore
    }

    @Override
    public void close() {
      // avoid real close logic touching internal state
    }
  }

  /**
   * Streaming PUT falls back to a non-streaming OzoneOutputStream for non-RATIS keys, e.g. EC.
   */
  @Test
  public void testGetCommitInfoFromOzoneOutputStream() throws IOException {
    OmKeyCommitInfo commitInfo = new OmKeyCommitInfo(1L, new LifecycleExpirationInfo(Instant.EPOCH, "rule1"));
    OzoneOutputStream inner = new OzoneOutputStream(new FakeKeyOutputStream(commitInfo), null);

    try (OzoneDataStreamOutput out = new OzoneDataStreamOutput(inner, null)) {
      assertNull(out.getKeyDataStreamOutput());
      assertSame(commitInfo, out.getCommitInfo().orElse(null));
    }
  }

  @Test
  public void testGetCommitInfoEmptyWithoutKeyStream() throws IOException {
    OutputStream stream = new OutputStream() {
      @Override
      public void write(int b) {
      }
    };

    try (OzoneDataStreamOutput out = new OzoneDataStreamOutput(new OzoneOutputStream(stream, null), null)) {
      assertFalse(out.getCommitInfo().isPresent());
    }
  }
}
