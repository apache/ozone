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

package org.apache.hadoop.ozone.om.execution;

import static org.apache.hadoop.ozone.util.MetricUtil.captureLatencyNs;

import com.google.protobuf.ServiceException;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import java.io.IOException;
import java.util.EnumSet;
import java.util.Set;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.ozone.om.OMPerformanceMetrics;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.OMAuditLogger;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.security.STSSecurityUtil;

/**
 * entry for execution flow for write request.
 */
public class OMExecutionFlow {

  // Issued by OM's own services only, which submit them to Ratis directly instead of going through this flow.
  // A new service-only type must be added here and to testInternalRequestRejectedFromClient.
  private static final Set<Type> INTERNAL_CMD_TYPES = EnumSet.of(Type.PurgeKeys, Type.PurgeDirectories,
      Type.DeleteOpenKeys, Type.AbortExpiredMultiPartUploads, Type.SnapshotMoveDeletedKeys,
      Type.SnapshotMoveTableKeys, Type.SnapshotPurge, Type.SetSnapshotProperty, Type.SetRangerServiceVersion,
      Type.QuotaRepair, Type.DeleteRevokedSTSTokens, Type.SaveLifecycleScanState, Type.CompleteFinalizeUpgrade);

  // Types whose OMClientRequest overrides postExecute.  The retry cache hits of other types skip creating the request.
  // A new override must be added here, which TestOMExecutionFlow#postExecuteCmdTypesMatchOverrides enforces.
  private static final Set<Type> POST_EXECUTE_CMD_TYPES = EnumSet.of(Type.RecoverLease);

  private final OzoneManager ozoneManager;
  private final OMPerformanceMetrics perfMetrics;

  public OMExecutionFlow(OzoneManager om) {
    this.ozoneManager = om;
    this.perfMetrics = ozoneManager.getPerfMetrics();
  }

  /**
   * External request handling.
   * 
   * @param omRequest the request
   * @return OMResponse the response of execution
   * @throws ServiceException the exception on execution
   */
  public OMResponse submit(OMRequest omRequest, boolean isWrite) throws ServiceException {
    // TODO: currently have only execution after ratis submission, but with new flow can have switch later
    return submitExecutionToRatis(omRequest, isWrite);
  }

  private OMResponse submitExecutionToRatis(OMRequest request, boolean isWrite) throws ServiceException {
    // 1. create client request and preExecute
    OMClientRequest omClientRequest = null;
    final OMRequest requestToSubmit;
    if (isWrite) {
      try {
        omClientRequest = createClientRequest(request);
        final OMClientRequest finalOmClientRequest = omClientRequest;
        OMRequest preExecuted = captureLatencyNs(perfMetrics.getPreExecuteLatencyNs(),
            () -> TracingUtil.executeInNewSpan("preExecute", () -> finalOmClientRequest.preExecute(ozoneManager)));
        requestToSubmit = preExecuted.hasAssumeS3Context()
            ? preExecuted.toBuilder().clearAssumeS3Context().build() : preExecuted;
      } catch (IOException ex) {
        if (omClientRequest != null) {
          OMAuditLogger.log(omClientRequest.getAuditBuilder());
          omClientRequest.handleRequestFailure(ozoneManager);
        }
        return OzoneManagerRatisUtils.createErrorResponse(request, ex);
      }
    } else {
      try {
        requestToSubmit = captureReadContext(request);
      } catch (IOException ex) {
        return OzoneManagerRatisUtils.createErrorResponse(request, ex);
      }
    }

    // 2. submit request to ratis
    final Span span = TracingUtil.createInternalSpan("submitToRatis");
    try (Scope ignored = span.makeCurrent()) {
      OMResponse response = ozoneManager.getOmRatisServer().submitRequest(requestToSubmit, isWrite);
      if (omClientRequest != null) {
        if (!response.getSuccess()) {
          TracingUtil.recordError(span, null);
          omClientRequest.handleRequestFailure(ozoneManager);
        } else {
          return postExecute(omClientRequest, request, response);
        }
      }
      return response;
    } catch (Exception e) {
      TracingUtil.recordError(span, e);
      throw e;
    } finally {
      span.end();
    }
  }

  /**
   * Runs post-execute steps on a successful write response served from the Ratis retry cache.
   */
  public OMResponse postExecute(OMRequest request, OMResponse response) {
    if (!hasPostExecute(request.getCmdType())) {
      return response;
    }
    final OMClientRequest omClientRequest;
    try {
      omClientRequest = createClientRequest(request);
    } catch (IOException ex) {
      // Creating the request handler may look up current metadata (such as bucket layout) that was deleted after the
      // request was applied. Return the cached response instead of failing an already-applied request.
      return response;
    }
    return postExecute(omClientRequest, request, response);
  }

  private OMResponse postExecute(OMClientRequest omClientRequest, OMRequest request, OMResponse response) {
    try {
      return omClientRequest.postExecute(ozoneManager, response);
    } catch (IOException ex) {
      return createPostExecuteErrorResponse(request, response, ex);
    }
  }

  static boolean hasPostExecute(Type cmdType) {
    return POST_EXECUTE_CMD_TYPES.contains(cmdType);
  }

  /** @return whether only OM's own services issue requests of the given type. */
  public static boolean isInternalCmdType(Type cmdType) {
    return INTERNAL_CMD_TYPES.contains(cmdType);
  }

  private OMClientRequest createClientRequest(OMRequest request) throws IOException {
    if (INTERNAL_CMD_TYPES.contains(request.getCmdType())) {
      throw new OMException(
          request.getCmdType() + " requests are not accepted from clients.", OMException.ResultCodes.PERMISSION_DENIED);
    }
    final OMClientRequest omClientRequest = OzoneManagerRatisUtils.createClientRequest(request, ozoneManager);
    assert (omClientRequest != null);
    return omClientRequest;
  }

  private static OMResponse createPostExecuteErrorResponse(OMRequest request, OMResponse response, IOException ex) {
    final OMResponse errorResponse = OzoneManagerRatisUtils.createErrorResponse(request, ex);
    return response.hasOmLockDetails() ?
        errorResponse.toBuilder().setOmLockDetails(response.getOmLockDetails()).build() : errorResponse;
  }

  /**
   * Captures authenticated request context on the RPC thread before submitting a read request to Ratis.
   */
  private OMRequest captureReadContext(OMRequest request) throws IOException {
    OMRequest.Builder requestBuilder = request.toBuilder()
        .setUserInfo(OMClientRequest.getAuthenticatedUserInfo(request));
    if (requestBuilder.hasS3Authentication()) {
      requestBuilder.setS3Authentication(
          STSSecurityUtil.resolveS3Authentication(requestBuilder.getS3Authentication(), ozoneManager));
    }
    return requestBuilder.build();
  }
}
