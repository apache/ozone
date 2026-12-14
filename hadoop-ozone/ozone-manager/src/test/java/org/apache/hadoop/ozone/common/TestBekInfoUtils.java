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

package org.apache.hadoop.ozone.common;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import org.apache.hadoop.crypto.key.KeyProvider;
import org.apache.hadoop.crypto.key.KeyProviderCryptoExtension;
import org.apache.hadoop.hdds.tracing.TestSpanCollector;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketEncryptionInfoProto;
import org.junit.jupiter.api.Test;

/**
 * Tests tracing of {@link BekInfoUtils}.
 */
public class TestBekInfoUtils {

  private static final BucketEncryptionInfoProto BEK = BucketEncryptionInfoProto.newBuilder()
      .setKeyName("key1")
      .build();

  @Test
  public void testGetBekInfoIsTraced() throws Exception {
    KeyProviderCryptoExtension kmsProvider = mock(KeyProviderCryptoExtension.class);
    KeyProvider.Metadata metadata = mock(KeyProvider.Metadata.class);
    when(metadata.getCipher()).thenReturn("AES/CTR/NoPadding");
    when(kmsProvider.getMetadata("key1")).thenReturn(metadata);

    try (TestSpanCollector collector = TestSpanCollector.install("om")) {
      TracingUtil.executeInNewSpan("request", () -> BekInfoUtils.getBekInfo(kmsProvider, BEK));

      collector.assertParent("BekInfoUtils.getBekInfo", "request");
      collector.assertNotError("BekInfoUtils.getBekInfo");
    }
  }

  @Test
  public void testGetBekInfoRecordsKmsFailureOnItsSpan() throws Exception {
    KeyProviderCryptoExtension kmsProvider = mock(KeyProviderCryptoExtension.class);
    when(kmsProvider.getMetadata("key1")).thenThrow(new IOException("kms down"));

    try (TestSpanCollector collector = TestSpanCollector.install("om")) {
      assertThrows(IOException.class,
          () -> TracingUtil.executeInNewSpan("request", () -> BekInfoUtils.getBekInfo(kmsProvider, BEK)));

      collector.assertError("BekInfoUtils.getBekInfo", "kms down");
      collector.assertExceptionRecorded("BekInfoUtils.getBekInfo", IOException.class);
    }
  }
}
