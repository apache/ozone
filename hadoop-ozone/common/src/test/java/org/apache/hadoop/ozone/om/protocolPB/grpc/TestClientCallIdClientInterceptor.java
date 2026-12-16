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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.hadoop.ozone.util.UUIDUtil;
import org.apache.ratis.thirdparty.io.grpc.CallOptions;
import org.apache.ratis.thirdparty.io.grpc.Channel;
import org.apache.ratis.thirdparty.io.grpc.ClientCall;
import org.apache.ratis.thirdparty.io.grpc.Context;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Test OM GRPC client interceptor to send the client ID and call ID.
 */
public class TestClientCallIdClientInterceptor {

  private ClientCall<Object, Object> delegate;
  private ClientCall<Object, Object> call;
  private ClientCall.Listener<Object> listener;
  private final byte[] clientId = UUIDUtil.randomUUIDBytes();

  @BeforeEach
  @SuppressWarnings("unchecked")
  public void setUp() {
    delegate = mock(ClientCall.class);
    Channel channel = mock(Channel.class);
    when(channel.newCall(any(), any())).thenReturn(delegate);
    listener = mock(ClientCall.Listener.class);
    call = new ClientCallIdClientInterceptor().interceptCall(mock(MethodDescriptor.class), CallOptions.DEFAULT,
        channel);
  }

  @Test
  public void testContextValuesAreSent() {
    Metadata headers = startInContext(Context.current()
        .withValue(GrpcClientConstants.CLIENT_ID_CTX_KEY, clientId)
        .withValue(GrpcClientConstants.CALL_ID_CTX_KEY, 7));

    assertArrayEquals(clientId, headers.get(GrpcClientConstants.CLIENT_ID_METADATA_KEY));
    assertEquals("7", headers.get(GrpcClientConstants.CALL_ID_METADATA_KEY));
  }

  @Test
  public void testNothingIsSentWithoutClientIdAndCallId() {
    Metadata headers = startInContext(Context.current().withValue(GrpcClientConstants.CALL_ID_CTX_KEY, 7));

    assertFalse(headers.containsKey(GrpcClientConstants.CLIENT_ID_METADATA_KEY));
    assertFalse(headers.containsKey(GrpcClientConstants.CALL_ID_METADATA_KEY));
  }

  @Test
  public void testNothingIsSentWithoutCallId() {
    Metadata headers = startInContext(Context.current().withValue(GrpcClientConstants.CLIENT_ID_CTX_KEY, clientId));

    assertFalse(headers.containsKey(GrpcClientConstants.CLIENT_ID_METADATA_KEY));
    assertFalse(headers.containsKey(GrpcClientConstants.CALL_ID_METADATA_KEY));
  }

  private Metadata startInContext(Context context) {
    Metadata headers = new Metadata();
    Context previous = context.attach();
    try {
      call.start(listener, headers);
    } finally {
      context.detach(previous);
    }
    verify(delegate).start(listener, headers);
    return headers;
  }
}
