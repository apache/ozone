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

import org.apache.ratis.thirdparty.io.grpc.CallOptions;
import org.apache.ratis.thirdparty.io.grpc.Channel;
import org.apache.ratis.thirdparty.io.grpc.ClientCall;
import org.apache.ratis.thirdparty.io.grpc.ClientInterceptor;
import org.apache.ratis.thirdparty.io.grpc.ForwardingClientCall;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;

/**
 * GRPC client side interceptor to send the client ID, call ID and retry count of a request,
 * so that OM can find a retried write in its retry cache.
 */
public class ClientCallIdClientInterceptor implements ClientInterceptor {
  @Override
  public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
      MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions, Channel channel) {
    return new ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT>(
        channel.newCall(methodDescriptor, callOptions)) {
      @Override
      public void start(Listener<RespT> responseListener, Metadata headers) {
        byte[] clientId = GrpcClientConstants.CLIENT_ID_CTX_KEY.get();
        Integer callId = GrpcClientConstants.CALL_ID_CTX_KEY.get();
        if (clientId != null && callId != null) {
          headers.put(GrpcClientConstants.CLIENT_ID_METADATA_KEY, clientId);
          headers.put(GrpcClientConstants.CALL_ID_METADATA_KEY, Integer.toString(callId));
          Integer retryCount = GrpcClientConstants.RETRY_COUNT_CTX_KEY.get();
          if (retryCount != null) {
            headers.put(GrpcClientConstants.RETRY_COUNT_METADATA_KEY, Integer.toString(retryCount));
          }
        }
        super.start(responseListener, headers);
      }
    };
  }
}
