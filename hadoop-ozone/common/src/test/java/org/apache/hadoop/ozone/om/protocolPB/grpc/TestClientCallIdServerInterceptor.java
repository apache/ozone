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

package org.apache.hadoop.ozone.om.protocolPB.grpc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.atomic.AtomicReference;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

/**
 * Test OM GRPC server interceptor to retrieve the client ID, call ID and retry count.
 */
public class TestClientCallIdServerInterceptor {

  private static final byte[] CLIENT_ID = new byte[GrpcClientConstants.CLIENT_ID_LENGTH];

  private final ClientCallIdServerInterceptor interceptor = new ClientCallIdServerInterceptor();
  private ServerCall<Object, Object> call;
  private ServerCallHandler<Object, Object> next;
  private Metadata headers;
  private final AtomicReference<byte[]> clientIdInContext = new AtomicReference<>();
  private final AtomicReference<Integer> callIdInContext = new AtomicReference<>();
  private final AtomicReference<Integer> retryCountInContext = new AtomicReference<>();

  @BeforeEach
  @SuppressWarnings("unchecked")
  public void setUp() {
    call = mock(ServerCall.class);
    next = mock(ServerCallHandler.class);
    headers = new Metadata();
    when(next.startCall(any(), any())).thenAnswer(invocation -> {
      clientIdInContext.set(GrpcClientConstants.CLIENT_ID_CTX_KEY.get());
      callIdInContext.set(GrpcClientConstants.CALL_ID_CTX_KEY.get());
      retryCountInContext.set(GrpcClientConstants.RETRY_COUNT_CTX_KEY.get());
      return new ServerCall.Listener<Object>() { };
    });
  }

  @Test
  public void testNoMetadataIsPassedOn() {
    interceptor.interceptCall(call, headers, next);

    verify(next).startCall(call, headers);
    verify(call, never()).close(any(), any());
    assertNull(clientIdInContext.get());
    assertNull(callIdInContext.get());
    assertNull(retryCountInContext.get());
  }

  @Test
  public void testMetadataIsPutInContext() {
    headers.put(GrpcClientConstants.CLIENT_ID_METADATA_KEY, CLIENT_ID);
    headers.put(GrpcClientConstants.CALL_ID_METADATA_KEY, "42");
    headers.put(GrpcClientConstants.RETRY_COUNT_METADATA_KEY, "3");

    interceptor.interceptCall(call, headers, next);

    verify(call, never()).close(any(), any());
    assertArrayEquals(CLIENT_ID, clientIdInContext.get());
    assertEquals(42, callIdInContext.get());
    assertEquals(3, retryCountInContext.get());
  }

  @Test
  public void testRetryCountIsOptional() {
    headers.put(GrpcClientConstants.CLIENT_ID_METADATA_KEY, CLIENT_ID);
    headers.put(GrpcClientConstants.CALL_ID_METADATA_KEY, String.valueOf(Integer.MAX_VALUE));

    interceptor.interceptCall(call, headers, next);

    verify(call, never()).close(any(), any());
    assertArrayEquals(CLIENT_ID, clientIdInContext.get());
    assertEquals(Integer.MAX_VALUE, callIdInContext.get());
    assertNull(retryCountInContext.get());
  }

  @Test
  public void testClientIdWithoutCallIdIsRejected() {
    headers.put(GrpcClientConstants.CLIENT_ID_METADATA_KEY, CLIENT_ID);
    assertRejected("Client ID and call ID must be sent together");
  }

  @Test
  public void testCallIdWithoutClientIdIsRejected() {
    headers.put(GrpcClientConstants.CALL_ID_METADATA_KEY, "1");
    assertRejected("Client ID and call ID must be sent together");
  }

  @Test
  public void testRetryCountAloneIsRejected() {
    headers.put(GrpcClientConstants.RETRY_COUNT_METADATA_KEY, "0");
    assertRejected("Client ID and call ID must be sent together");
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 15, 17})
  public void testClientIdOfWrongLengthIsRejected(int length) {
    headers.put(GrpcClientConstants.CLIENT_ID_METADATA_KEY, new byte[length]);
    headers.put(GrpcClientConstants.CALL_ID_METADATA_KEY, "1");
    assertRejected("Client ID must be 16 bytes, but was " + length);
  }

  @ParameterizedTest
  @ValueSource(strings = {"0", "-1", "abc", "2147483648"})
  public void testInvalidCallIdIsRejected(String callId) {
    headers.put(GrpcClientConstants.CLIENT_ID_METADATA_KEY, CLIENT_ID);
    headers.put(GrpcClientConstants.CALL_ID_METADATA_KEY, callId);
    assertRejected("Call ID must be a positive integer, but was " + callId);
  }

  @ParameterizedTest
  @ValueSource(strings = {"-1", "abc"})
  public void testInvalidRetryCountIsRejected(String retryCount) {
    headers.put(GrpcClientConstants.CLIENT_ID_METADATA_KEY, CLIENT_ID);
    headers.put(GrpcClientConstants.CALL_ID_METADATA_KEY, "1");
    headers.put(GrpcClientConstants.RETRY_COUNT_METADATA_KEY, retryCount);
    assertRejected("Retry count must be a non-negative integer, but was " + retryCount);
  }

  private void assertRejected(String expectedDescription) {
    interceptor.interceptCall(call, headers, next);

    ArgumentCaptor<Status> status = ArgumentCaptor.forClass(Status.class);
    verify(call).close(status.capture(), any());
    assertEquals(Status.Code.INVALID_ARGUMENT, status.getValue().getCode());
    assertEquals(expectedDescription, status.getValue().getDescription());
    verify(next, never()).startCall(any(), any());
  }
}
