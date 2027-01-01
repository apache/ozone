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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_KEY;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PRECOND_FAILED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.HEAD;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.EnumUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.scm.client.HddsClientUtils;
import org.apache.hadoop.ozone.audit.AuditEventStatus;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.ErrorInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyEntry;
import org.apache.hadoop.ozone.s3.endpoint.MultiDeleteRequest.DeleteObject;
import org.apache.hadoop.ozone.s3.endpoint.MultiDeleteResponse.DeletedObject;
import org.apache.hadoop.ozone.s3.endpoint.MultiDeleteResponse.Error;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.hadoop.ozone.s3.util.S3Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Bucket level rest endpoints.
 */
@Path("/{bucket}")
public class BucketEndpoint extends BucketOperationHandler {

  private static final String BUCKET = "bucket";

  private static final Logger LOG =
      LoggerFactory.getLogger(BucketEndpoint.class);

  private BucketOperationHandler handler;

  /**
   * Rest endpoint to list objects in a specific bucket.
   * <p>
   * See: https://docs.aws.amazon.com/AmazonS3/latest/API/v2-RESTBucketGET.html
   * for more details.
   */
  @GET
  public Response get(
      @PathParam(BUCKET) String bucketName
  ) throws OS3Exception, IOException {
    S3RequestContext context = new S3RequestContext(this, S3GAction.GET_BUCKET);
    try {
      return handler.handleGetRequest(context, bucketName);
    } catch (OMException ex) {
      throw newError(bucketName, ex);
    }
  }

  @Override
  Response handleGetRequest(S3RequestContext context, String bucketName) throws IOException, OS3Exception {
    return BucketListing.list(this, context, bucketName);
  }

  @PUT
  public Response put(
      @PathParam(BUCKET) String bucketName,
      InputStream body
  ) throws IOException, OS3Exception {
    S3RequestContext context = new S3RequestContext(this, S3GAction.CREATE_BUCKET);
    try {
      return handler.handlePutRequest(context, bucketName, body);
    } catch (OMException ex) {
      if (ex.getResult() == ResultCodes.BUCKET_ALREADY_EXISTS) {
        throw newDuplicateBucketError(bucketName, ex);
      }
      throw newError(bucketName, ex);
    }
  }

  @Override
  Response handlePutRequest(S3RequestContext context, String bucketName, InputStream body) {
    throw newError(S3ErrorTable.NOT_IMPLEMENTED, "PUT bucket");
  }

  /**
   * Rest endpoint to check the existence of a bucket.
   * <p>
   * See: https://docs.aws.amazon.com/AmazonS3/latest/API/RESTBucketHEAD.html
   * for more details.
   */
  @HEAD
  public Response head(@PathParam(BUCKET) String bucketName)
      throws OS3Exception, IOException {
    S3RequestContext context = new S3RequestContext(this, S3GAction.HEAD_BUCKET);
    long startNanos = context.getStartNanos();
    try {
      OzoneBucket bucket = context.getBucket(bucketName);
      S3Owner.verifyBucketOwnerCondition(getHeaders(), bucketName, bucket.getOwner());
      auditReadSuccess(context.getAction());
      getMetrics().updateHeadBucketSuccessStats(startNanos);
      return Response.ok().build();
    } catch (OMException e) {
      auditReadFailure(context.getAction(), e);
      throw newError(bucketName, e);
    } catch (Exception e) {
      auditReadFailure(context.getAction(), e);
      throw e;
    }
  }

  /**
   * Rest endpoint to delete specific bucket.
   * <p>
   * See: https://docs.aws.amazon.com/AmazonS3/latest/API/RESTBucketDELETE.html
   * for more details.
   */
  @DELETE
  public Response delete(@PathParam(BUCKET) String bucketName)
      throws IOException, OS3Exception {
    S3RequestContext context = new S3RequestContext(this, S3GAction.DELETE_BUCKET);
    try {
      return handler.handleDeleteRequest(context, bucketName);
    } catch (OMException ex) {
      throw newError(bucketName, ex);
    }
  }

  @Override
  Response handleDeleteRequest(S3RequestContext context, String bucketName) {
    throw newError(S3ErrorTable.NOT_IMPLEMENTED, "DELETE bucket");
  }

  /**
   * Implement multi delete.
   * <p>
   * see: https://docs.aws.amazon
   * .com/AmazonS3/latest/API/multiobjectdeleteapi.html
   */
  @POST
  @Produces(MediaType.APPLICATION_XML)
  public MultiDeleteResponse multiDelete(
      @PathParam(BUCKET) String bucketName,
      @QueryParam(QueryParams.DELETE) String delete,
      MultiDeleteRequest request
  ) throws OS3Exception, IOException {
    S3RequestContext context = new S3RequestContext(this, S3GAction.MULTI_DELETE);
    // Content-MD5 is the integrity check for this body. Reject a mismatch before any key is deleted.
    validateDeleteContentMD5(bucketName, request);

    List<DeleteObject> objects = Objects.requireNonNullElse(request.getObjects(), Collections.emptyList());
    if (objects.size() > S3Consts.S3_DELETE_OBJECTS_MAX_KEYS) {
      throw newError(S3ErrorTable.MALFORMED_XML, bucketName);
    }

    // Only the null version can be deleted; ignoring any other VersionId would delete the current object instead.
    if (objects.stream().anyMatch(o -> isUnsupportedVersionId(o.getVersionId()))) {
      throw newError(S3ErrorTable.NOT_IMPLEMENTED, bucketName);
    }

    // A blank ETag cannot match any object; ignoring it would delete the object without the check the client wants.
    if (objects.stream().anyMatch(o -> o.hasDeletePrecondition() && StringUtils.isBlank(o.getETag()))) {
      OS3Exception ex = newError(S3ErrorTable.INVALID_REQUEST, bucketName);
      ex.setErrorMessage("ETag cannot be empty.");
      throw ex;
    }

    final OzoneBucket bucket;
    try {
      bucket = context.getBucket(bucketName);
    } catch (OMException ex) {
      throw newError(bucketName, ex);
    } catch (IOException ex) {
      throw newError(S3ErrorTable.INTERNAL_ERROR, bucketName, ex);
    }
    MultiDeleteResponse result = new MultiDeleteResponse();
    boolean conditional = request.hasDeletePrecondition();
    List<String> keyNames = new ArrayList<>();
    List<OmKeyEntry> entries = new ArrayList<>();
    for (DeleteObject object : objects) {
      if (!conditional) {
        keyNames.add(object.getKey());
        continue;
      }
      String expectedETag = object.hasDeletePrecondition()
          ? S3ConditionalRequest.parseDeleteCondition(object.getETag()).getExpectedETag() : null;
      entries.add(new OmKeyEntry(object.getKey(), expectedETag));
    }

    List<String> failedDeletes = new ArrayList<>();
    Map<?, ErrorInfo> errors = Collections.emptyMap();
    if (request.getObjects() != null) {
      long startNanos = context.getStartNanos();
      try {
        S3Owner.verifyBucketOwnerCondition(getHeaders(), bucketName, bucket.getOwner());
        errors = conditional ? bucket.deleteKeyEntries(entries, true) : bucket.deleteKeys(keyNames, true);
        getMetrics().updateDeleteKeySuccessStats(startNanos);
      } catch (IOException ex) {
        getMetrics().updateDeleteKeyFailureStats(startNanos);
        // The batch failed as a whole, so no key is reported as deleted.
        objects.forEach(object -> failedDeletes.add(object.getKey()));
        final OMException omEx = (OMException) HddsClientUtils.containsException(ex, OMException.class);
        auditMultiDeleteFailure(context, failedDeletes, omEx != null ? omEx : ex);
        if (omEx != null) {
          throw newError(bucketName, omEx);
        }
        LOG.error("Delete key failed: {}", ex.getMessage());
        result.addError(new Error("ALL", S3ErrorTable.INTERNAL_ERROR.getCode(), ex.getMessage()));
        return result;
      }
    }

    for (int i = 0; i < objects.size(); i++) {
      DeleteObject object = objects.get(i);
      ErrorInfo error = errors.get(conditional ? i : object.getKey());
      ResultCodes code = error == null ? null
          : EnumUtils.getEnum(ResultCodes.class, error.getCode(), ResultCodes.INTERNAL_ERROR);
      boolean missing = code == ResultCodes.KEY_NOT_FOUND;
      if (error == null || (missing && !object.hasDeletePrecondition()) ||
          (conditional && code == ResultCodes.DIRECTORY_NOT_EMPTY)) {
        if (!request.isQuiet()) {
          DeletedObject deleted = new DeletedObject(object.getKey());
          deleted.setVersionId(object.getVersionId());
          result.addDeleted(deleted);
        }
        continue;
      }
      failedDeletes.add(object.getKey());
      // A condition cannot match a missing key, so report NoSuchKey rather than PreconditionFailed.
      S3ErrorTable s3Error = S3ErrorTable.translateResultCode(code);
      boolean useS3Message = s3Error == PRECOND_FAILED || s3Error == NO_SUCH_KEY;
      String message = useS3Message ? s3Error.getErrorMessage() : error.getMessage();
      addError(result, object, s3Error.getCode(), message);
    }

    if (!result.getErrors().isEmpty()) {
      auditMultiDeleteFailure(context, failedDeletes, new Exception("MultiDelete Exception"));
    } else {
      AuditMessage.Builder message = auditMessageFor(context.getAction());
      message.getParams().put("failedDeletes", failedDeletes.toString());
      AUDIT.logWriteSuccess(message.withResult(AuditEventStatus.SUCCESS).build());
    }

    return result;
  }

  private void validateDeleteContentMD5(String bucketName, MultiDeleteRequest request) throws OS3Exception {
    String clientContentMD5 = getHeaders().getHeaderString(S3Consts.CHECKSUM_HEADER);
    if (clientContentMD5 != null) {
      S3Utils.validateContentMD5(clientContentMD5, request.getBodyContentMD5(), bucketName);
    }
  }

  private static void addError(MultiDeleteResponse result, DeleteObject deleteObject, String code, String message) {
    Error error = new Error(deleteObject.getKey(), code, message);
    error.setVersionId(deleteObject.getVersionId());
    result.addError(error);
  }

  void auditMultiDeleteFailure(S3RequestContext context, List<String> deleteKeys, Throwable ex) {
    final AuditMessage.Builder message = auditMessageFor(context.getAction());
    message.getParams().put("failedDeletes", deleteKeys.toString());
    AUDIT.logWriteFailure(message.withResult(AuditEventStatus.FAILURE)
        .withException(ex).build());
  }

  @Override
  protected void init() {
    // initialize handlers
    BucketOperationHandler chain = BucketOperationHandlerChain.newBuilder(this)
        .add(new BucketGetLocationHandler())
        .add(new BucketAclHandler())
        .add(new ListMultipartUploadsHandler())
        .add(new BucketTaggingHandler())
        .add(new BucketLifecycleHandler())
        .add(new BucketOperationNotImplementedHandler())
        .add(new BucketCrudHandler())
        .add(this)
        .build();
    handler = new AuditingBucketOperationHandler(chain);
  }
}
