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

package org.apache.hadoop.hdds.protocolPB;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.opentelemetry.api.trace.SpanKind;
import java.io.IOException;
import org.apache.hadoop.hdds.protocol.proto.SCMSecretKeyProtocolProtos.SCMGetCheckAndRotateResponse;
import org.apache.hadoop.hdds.protocol.proto.SCMSecretKeyProtocolProtos.SCMSecretKeyProtocolService.BlockingInterface;
import org.apache.hadoop.hdds.protocol.proto.SCMSecretKeyProtocolProtos.SCMSecretKeyRequest;
import org.apache.hadoop.hdds.protocol.proto.SCMSecretKeyProtocolProtos.SCMSecretKeyResponse;
import org.apache.hadoop.hdds.protocol.proto.SCMSecretKeyProtocolProtos.Status;
import org.apache.hadoop.hdds.protocol.proto.SCMSecretKeyProtocolProtos.Type;
import org.apache.hadoop.hdds.scm.proxy.SecretKeyProtocolFailoverProxyProvider;
import org.apache.hadoop.hdds.security.exception.SCMSecretKeyException;
import org.apache.hadoop.hdds.tracing.TestSpanCollector;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.io.retry.FailoverProxyProvider.ProxyInfo;
import org.apache.hadoop.io_.retry.RetryPolicies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * Tests tracing of the calls of {@link SecretKeyProtocolClientSideTranslatorPB} to SCM.
 */
public class TestSecretKeyProtocolClientSideTranslatorPB {

  private static final String SPAN_NAME = "SecretKeyProtocolClientSideTranslatorPB.CheckAndRotate";

  private final BlockingInterface rpc = mock(BlockingInterface.class);
  private SecretKeyProtocolClientSideTranslatorPB client;

  @BeforeEach
  @SuppressWarnings("unchecked")
  public void setUp() {
    SecretKeyProtocolFailoverProxyProvider<BlockingInterface> provider =
        mock(SecretKeyProtocolFailoverProxyProvider.class);
    when(provider.getInterface()).thenReturn(BlockingInterface.class);
    when(provider.getProxy()).thenReturn(new ProxyInfo<>(rpc, "scm"));
    when(provider.getRetryPolicy()).thenReturn(RetryPolicies.TRY_ONCE_THEN_FAIL);
    client = new SecretKeyProtocolClientSideTranslatorPB(provider, BlockingInterface.class);
  }

  @Test
  public void testRequestIsTracedAndExportsItsSpan() throws Exception {
    when(rpc.submitRequest(isNull(), any(SCMSecretKeyRequest.class))).thenReturn(response(Status.OK));

    try (TestSpanCollector collector = TestSpanCollector.install("om")) {
      assertTrue(TracingUtil.executeInNewSpan("request", () -> client.checkAndRotate(false)));

      collector.assertParent(SPAN_NAME, "request");
      collector.assertKind(SPAN_NAME, SpanKind.CLIENT);
      ArgumentCaptor<SCMSecretKeyRequest> sent = ArgumentCaptor.forClass(SCMSecretKeyRequest.class);
      verify(rpc).submitRequest(isNull(), sent.capture());
      assertFalse(sent.getValue().getTraceID().isEmpty());
    }
  }

  @Test
  public void testFailureIsRecordedOnItsSpan() throws Exception {
    when(rpc.submitRequest(isNull(), any(SCMSecretKeyRequest.class))).thenReturn(response(Status.INTERNAL_ERROR));

    try (TestSpanCollector collector = TestSpanCollector.install("om")) {
      assertThrows(IOException.class, () -> client.checkAndRotate(false));

      collector.assertError(SPAN_NAME, "");
      collector.assertExceptionRecorded(SPAN_NAME, SCMSecretKeyException.class);
    }
  }

  private static SCMSecretKeyResponse response(Status status) {
    return SCMSecretKeyResponse.newBuilder()
        .setCmdType(Type.CheckAndRotate)
        .setStatus(status)
        .setCheckAndRotateResponseProto(SCMGetCheckAndRotateResponse.newBuilder().setStatus(true))
        .build();
  }
}
