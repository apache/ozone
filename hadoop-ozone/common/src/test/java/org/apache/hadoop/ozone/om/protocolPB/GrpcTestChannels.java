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

package org.apache.hadoop.ozone.om.protocolPB;

import java.util.function.Function;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.ratis.thirdparty.io.grpc.CallOptions;
import org.apache.ratis.thirdparty.io.grpc.Channel;
import org.apache.ratis.thirdparty.io.grpc.ClientCall;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;

/** Test channels for unary OM requests. */
public final class GrpcTestChannels {
  private GrpcTestChannels() {
  }

  /** Returns a channel that forwards requests to the handler and preserves gRPC error trailers. */
  public static Channel createChannel(String authority, Function<OMRequest, OMResponse> handler) {
    return new Channel() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
          MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
        return new ClientCall<ReqT, RespT>() {
          private Listener<RespT> listener;

          @Override
          public void start(Listener<RespT> responseListener, Metadata headers) {
            listener = responseListener;
          }

          @Override
          public void request(int numMessages) {
          }

          @Override
          public void cancel(String message, Throwable cause) {
          }

          @Override
          public void halfClose() {
          }

          @Override
          @SuppressWarnings("unchecked")
          public void sendMessage(ReqT message) {
            final OMResponse response;
            try {
              response = handler.apply((OMRequest) message);
            } catch (StatusRuntimeException e) {
              listener.onClose(e.getStatus(), e.getTrailers() != null ? e.getTrailers() : new Metadata());
              return;
            }
            listener.onMessage((RespT) response);
            listener.onClose(Status.OK, new Metadata());
          }
        };
      }

      @Override
      public String authority() {
        return authority;
      }
    };
  }
}
