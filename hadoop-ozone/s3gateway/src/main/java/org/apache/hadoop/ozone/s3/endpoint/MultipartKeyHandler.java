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

package org.apache.hadoop.ozone.s3.endpoint;

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_UPLOAD;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;

import java.io.IOException;
import java.time.Instant;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.ResponseBuilder;
import javax.ws.rs.core.Response.Status;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.AuditLogger.PerformanceStringBuilder;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.OzoneMultipartUploadPartListParts;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.LifecycleAbortInfo;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3StorageType;

/**
 * Handles MPU (Multipart Upload) non-POST operations for object key endpoint.
 */
class MultipartKeyHandler extends ObjectOperationHandler {

  @Override
  Response handleGetRequest(ObjectEndpoint.ObjectRequestContext context, String keyPath)
      throws IOException, OS3Exception {

    final String uploadId = queryParams().get(QueryParams.UPLOAD_ID);
    if (uploadId == null) {
      // not MPU -> let next handler run
      return null;
    }

    context.setAction(S3GAction.LIST_PARTS);

    final int maxParts = queryParams().getInt(QueryParams.MAX_PARTS, 1000);
    final String partNumberMarker = queryParams().get(QueryParams.PART_NUMBER_MARKER);
    final AuditLogger.PerformanceStringBuilder perf = context.getPerf();

    try {
      if (maxParts <= 0) {
        throw newError(S3ErrorTable.INVALID_ARGUMENT, QueryParams.MAX_PARTS).withMessage("max-parts must be positive");
      }
      ServerSideEncryption.rejectCustomerKey(getHeaders(), keyPath);
      int partMarker = parsePartNumberMarker(partNumberMarker);
      Response response = listParts(context.getCachedVolumeName(), context.getBucketName(), keyPath, uploadId,
          partMarker, maxParts, perf);
      long opLatencyNs = getMetrics().updateListPartsSuccessStats(context.getStartNanos());
      perf.appendOpLatencyNanos(opLatencyNs);
      return response;

    } catch (IOException | RuntimeException ex) {
      getMetrics().updateListPartsFailureStats(context.getStartNanos());
      throw ex;
    }
  }

  @Override
  Response handleDeleteRequest(ObjectEndpoint.ObjectRequestContext context, String keyPath)
      throws IOException, OS3Exception {

    final String uploadId = queryParams().get(QueryParams.UPLOAD_ID);
    if (uploadId == null) {
      // not MPU -> let next handler run
      return null;
    }

    context.setAction(S3GAction.ABORT_MULTIPART_UPLOAD);

    try {
      if (uploadId.isEmpty()) {
        // An empty uploadId names no upload. Letting the next handler run would turn this abort into a delete of the
        // committed key.
        throw newError(S3ErrorTable.NO_SUCH_UPLOAD, uploadId);
      }
      Response r = abortMultipartUpload(context.getCachedVolumeName(), context.getBucketName(), keyPath, uploadId);

      getMetrics().updateAbortMultipartUploadSuccessStats(context.getStartNanos());
      return r;

    } catch (IOException | RuntimeException ex) {
      getMetrics().updateAbortMultipartUploadFailureStats(context.getStartNanos());
      throw ex;
    }
  }

  private Response abortMultipartUpload(String volumeName, String bucket,
      String key, String uploadId) throws IOException, OS3Exception {
    try {
      getClientProtocol().abortMultipartUpload(volumeName, bucket, key, uploadId);
    } catch (OMException ex) {
      if (ex.getResult() == ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR) {
        throw newError(S3ErrorTable.NO_SUCH_UPLOAD, uploadId, ex);
      }
      throw ex;
    }
    return Response.status(Status.NO_CONTENT).build();
  }

  /**
   * Returns response for the listParts request.
   * See: https://docs.aws.amazon.com/AmazonS3/latest/API/mpUploadListParts.html
   * @param volumeName
   * @param bucketName
   * @param key
   * @param uploadId
   * @param partNumberMarker
   * @param maxParts
   * @return
   * @throws IOException
   * @throws OS3Exception
   */
  private Response listParts(String volumeName, String bucketName, String key, String uploadId,
      int partNumberMarker, int maxParts,
      PerformanceStringBuilder perf)
      throws IOException, OS3Exception {

    ListPartsResponse resp = new ListPartsResponse();
    LifecycleAbortInfo abortInfo;

    try {
      OzoneMultipartUploadPartListParts parts =
          getClientProtocol().listParts(volumeName, bucketName, key, uploadId,
              partNumberMarker, maxParts);
      abortInfo = parts.getLifecycleAbortInfo();

      resp.setBucket(bucketName);
      resp.setKey(key);
      resp.setUploadID(uploadId);
      resp.setMaxParts(maxParts);
      resp.setPartNumberMarker(partNumberMarker);
      resp.setTruncated(false);

      resp.setStorageClass(S3StorageType.fromReplicationConfig(
          parts.getReplicationConfig()).toString());

      if (parts.isTruncated()) {
        resp.setTruncated(true);
        resp.setNextPartNumberMarker(parts.getNextPartNumberMarker());
      }

      parts.getPartInfoList().forEach(p -> {
        ListPartsResponse.Part part = new ListPartsResponse.Part();
        part.setPartNumber(p.getPartNumber());
        part.setETag(StringUtils.isNotEmpty(p.getETag()) ? p.getETag() : p.getPartName());
        part.setSize(p.getSize());
        part.setLastModified(Instant.ofEpochMilli(p.getModificationTime()));
        resp.addPart(part);
      });

    } catch (OMException ex) {
      if (ex.getResult() == ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR) {
        throw newError(NO_SUCH_UPLOAD, uploadId, ex);
      } else if (isExpiredToken(ex)) {
        throw newError(S3ErrorTable.EXPIRED_TOKEN, bucketName + "/" + key + "/" + uploadId, ex);
      } else if (isAccessDenied(ex)) {
        throw newError(S3ErrorTable.ACCESS_DENIED,
            bucketName + "/" + key + "/" + uploadId, ex);
      }
      throw ex;
    }

    perf.appendCount(resp.getPartList().size());
    ResponseBuilder responseBuilder = Response.status(Status.OK).entity(resp);
    ObjectEndpoint.addAbortHeadersIfAny(responseBuilder, abortInfo);
    return responseBuilder.build();
  }
}
