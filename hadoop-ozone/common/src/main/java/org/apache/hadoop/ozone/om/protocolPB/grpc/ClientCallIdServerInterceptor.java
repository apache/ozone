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

import org.apache.ratis.thirdparty.io.grpc.Context;
import org.apache.ratis.thirdparty.io.grpc.Contexts;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor;
import org.apache.ratis.thirdparty.io.grpc.Status;

/**
 * GRPC server side interceptor to retrieve the client ID, call ID and retry count of a request.
 * A request without them is passed on unchanged; a request with an incomplete or malformed set
 * is rejected with {@link Status#INVALID_ARGUMENT}.
 */
public class ClientCallIdServerInterceptor implements ServerInterceptor {
  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
    byte[] clientId = headers.get(GrpcClientConstants.CLIENT_ID_METADATA_KEY);
    String callIdValue = headers.get(GrpcClientConstants.CALL_ID_METADATA_KEY);
    String retryCountValue = headers.get(GrpcClientConstants.RETRY_COUNT_METADATA_KEY);
    if (clientId == null && callIdValue == null && retryCountValue == null) {
      return next.startCall(call, headers);
    }

    String error = null;
    Integer callId = null;
    Integer retryCount = null;
    if (clientId == null || callIdValue == null) {
      error = "Client ID and call ID must be sent together";
    } else if (clientId.length != GrpcClientConstants.CLIENT_ID_LENGTH) {
      error = "Client ID must be " + GrpcClientConstants.CLIENT_ID_LENGTH + " bytes, but was " + clientId.length;
    } else {
      callId = parse(callIdValue);
      if (callId == null || callId <= 0) {
        error = "Call ID must be a positive integer, but was " + callIdValue;
      } else if (retryCountValue != null) {
        retryCount = parse(retryCountValue);
        if (retryCount == null || retryCount < 0) {
          error = "Retry count must be a non-negative integer, but was " + retryCountValue;
        }
      }
    }
    if (error != null) {
      call.close(Status.INVALID_ARGUMENT.withDescription(error), new Metadata());
      return new ServerCall.Listener<ReqT>() { };
    }

    Context ctx = Context.current()
        .withValue(GrpcClientConstants.CLIENT_ID_CTX_KEY, clientId)
        .withValue(GrpcClientConstants.CALL_ID_CTX_KEY, callId)
        .withValue(GrpcClientConstants.RETRY_COUNT_CTX_KEY, retryCount);
    return Contexts.interceptCall(ctx, call, headers, next);
  }

  private static Integer parse(String value) {
    try {
      return Integer.parseInt(value);
    } catch (NumberFormatException e) {
      return null;
    }
  }
}
