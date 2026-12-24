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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.function.Supplier;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.io.input.BoundedInputStream;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.s3.endpoint.ObjectEndpoint.ObjectRequestContext;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Utils;
import org.apache.ratis.util.MemoizedSupplier;

/**
 * Handle requests for object legal hold.
 * <p>
 * Only {@code GetObjectLegalHold} and {@code PutObjectLegalHold} are implemented; other HTTP methods of
 * {@code ?legal-hold} are rejected.
 */
class ObjectLegalHoldHandler extends ObjectOperationHandler {

  private static final Supplier<LegalHoldUnmarshaller> UNMARSHALLER =
      MemoizedSupplier.valueOf(LegalHoldUnmarshaller::new);

  @Override
  Response handleGetRequest(ObjectRequestContext context, String keyName) throws IOException, OS3Exception {
    if (context.ignore(getAction())) {
      return null;
    }
    try {
      // Versioning is not implemented; ignoring versionId would return the legal hold of the current object.
      if (isUnsupportedVersionId(queryParams().get(S3Consts.QueryParams.VERSION_ID))) {
        throw newError(NOT_IMPLEMENTED, keyName);
      }
      boolean legalHold = getClientProtocol().getObjectLegalHold(null, context.getBucketName(), keyName);
      getMetrics().updateGetObjectLegalHoldSuccessStats(context.getStartNanos());
      return Response.ok(S3LegalHold.fromLegalHold(legalHold), MediaType.APPLICATION_XML_TYPE).build();
    } catch (Exception e) {
      getMetrics().updateGetObjectLegalHoldFailureStats(context.getStartNanos());
      throw e;
    }
  }

  @Override
  Response handlePutRequest(ObjectRequestContext context, String keyName, InputStream body) throws IOException {
    if (context.ignore(getAction())) {
      return null;
    }

    try {
      // Versioning is not implemented; ignoring versionId would change the legal hold of the current object.
      if (isUnsupportedVersionId(queryParams().get(S3Consts.QueryParams.VERSION_ID))) {
        throw newError(NOT_IMPLEMENTED, keyName);
      }
      boolean legalHold = readLegalHold(body, keyName);

      getClientProtocol().setObjectLegalHold(context.getCachedVolumeName(), context.getBucketName(), keyName,
          legalHold);

      getMetrics().updatePutObjectLegalHoldSuccessStats(context.getStartNanos());
      return Response.ok().build();
    } catch (Exception e) {
      getMetrics().updatePutObjectLegalHoldFailureStats(context.getStartNanos());
      throw e;
    }
  }

  private boolean readLegalHold(InputStream body, String keyName) throws IOException {
    byte[] xml = IOUtils.toByteArray(BoundedInputStream.builder()
        .setInputStream(body)
        .setMaxCount(S3Consts.S3_OBJECT_LOCK_MAX_BODY_SIZE + 1L)
        .setPropagateClose(false)
        .get());
    if (xml.length > S3Consts.S3_OBJECT_LOCK_MAX_BODY_SIZE) {
      throw newError(PAYLOAD_TOO_LARGE, keyName);
    }

    // Content-MD5 is the integrity check for this body. Reject a mismatch before the legal hold is changed.
    String clientContentMD5 = getHeaders().getHeaderString(S3Consts.CHECKSUM_HEADER);
    if (clientContentMD5 != null) {
      S3Utils.validateContentMD5(clientContentMD5, DigestUtils.md5Hex(xml), keyName);
    }

    try {
      return UNMARSHALLER.get().readFrom(new ByteArrayInputStream(xml)).toLegalHold();
    } catch (Exception ex) {
      OS3Exception exception = newError(MALFORMED_XML, keyName, ex);
      exception.setErrorMessage(exception.getErrorMessage() + ". " + ex.getMessage());
      throw exception;
    }
  }

  @Override
  S3GAction getAction() {
    if (queryParams().get(S3Consts.QueryParams.LEGAL_HOLD) == null) {
      return null;
    }
    switch (getContext().getMethod()) {
    case HttpMethod.GET:
      return S3GAction.GET_OBJECT_LEGAL_HOLD;
    case HttpMethod.PUT:
      return S3GAction.PUT_OBJECT_LEGAL_HOLD;
    default:
      return S3GAction.NOT_IMPLEMENTED;
    }
  }
}
