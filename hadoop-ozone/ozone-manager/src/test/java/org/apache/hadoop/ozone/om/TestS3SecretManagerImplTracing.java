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

package org.apache.hadoop.ozone.om;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.opentelemetry.api.trace.SpanKind;
import java.io.IOException;
import org.apache.hadoop.hdds.tracing.TestSpanCollector;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.ozone.om.helpers.S3SecretValue;
import org.junit.jupiter.api.Test;

/**
 * Tests tracing of the calls of {@link S3SecretManagerImpl} to the S3 secret store.
 */
public class TestS3SecretManagerImplTracing {

  private static final String USER = "user1";

  private final S3SecretStore store = mock(S3SecretStore.class);
  private final S3SecretCache cache = mock(S3SecretCache.class);
  private final S3SecretManagerImpl manager = new S3SecretManagerImpl(store, cache);

  @Test
  public void testGetSecretFromStoreIsTraced() throws Exception {
    when(store.getSecret(USER)).thenReturn(S3SecretValue.of(USER, "secret"));

    try (TestSpanCollector collector = TestSpanCollector.install("om")) {
      TracingUtil.executeInNewSpan("request", () -> manager.getSecret(USER));

      collector.assertParent("S3SecretStore.getSecret", "request");
      collector.assertKind("S3SecretStore.getSecret", SpanKind.CLIENT);
    }
  }

  @Test
  public void testGetSecretFromCacheIsNotTraced() throws Exception {
    when(cache.get(USER)).thenReturn(S3SecretValue.of(USER, "secret"));

    try (TestSpanCollector collector = TestSpanCollector.install("om")) {
      manager.getSecret(USER);

      collector.assertNoSpan("S3SecretStore.getSecret");
    }
  }

  @Test
  public void testStoreAndRevokeSecretAreTraced() throws Exception {
    try (TestSpanCollector collector = TestSpanCollector.install("om")) {
      manager.storeSecret(USER, S3SecretValue.of(USER, "secret"));
      manager.revokeSecret(USER);

      collector.assertKind("S3SecretStore.storeSecret", SpanKind.CLIENT);
      collector.assertKind("S3SecretStore.revokeSecret", SpanKind.CLIENT);
    }
  }

  @Test
  public void testStoreFailureIsRecordedOnItsSpan() throws Exception {
    doThrow(new IOException("vault down")).when(store).revokeSecret(USER);

    try (TestSpanCollector collector = TestSpanCollector.install("om")) {
      assertThrows(IOException.class, () -> manager.revokeSecret(USER));

      collector.assertError("S3SecretStore.revokeSecret", "vault down");
      collector.assertExceptionRecorded("S3SecretStore.revokeSecret", IOException.class);
    }
  }
}
