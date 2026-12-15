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

import static org.apache.hadoop.ozone.OzoneConsts.ETAG;
import static org.apache.hadoop.ozone.OzoneConsts.OZONE_URI_DELIMITER;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_LIST_KEYS_SHALLOW_ENABLED;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_LIST_KEYS_SHALLOW_ENABLED_DEFAULT;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_LIST_MAX_KEYS_LIMIT;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_LIST_MAX_KEYS_LIMIT_DEFAULT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.ENCODING_TYPE;
import static org.apache.hadoop.ozone.s3.util.S3Utils.wrapInQuotes;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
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
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.scm.client.HddsClientUtils;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.audit.AuditEventStatus;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.ErrorInfo;
import org.apache.hadoop.ozone.s3.commontypes.EncodingTypeObject;
import org.apache.hadoop.ozone.s3.commontypes.KeyMetadata;
import org.apache.hadoop.ozone.s3.endpoint.MultiDeleteRequest.DeleteObject;
import org.apache.hadoop.ozone.s3.endpoint.MultiDeleteResponse.DeletedObject;
import org.apache.hadoop.ozone.s3.endpoint.MultiDeleteResponse.Error;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.ContinueToken;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.hadoop.ozone.s3.util.S3StorageType;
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

  private boolean listKeysShallowEnabled;
  private int maxKeysLimit = 1000;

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
    if (isListObjectVersions()) {
      context.setAction(S3GAction.LIST_OBJECT_VERSIONS);
    }
    final String continueToken = isListObjectVersions() ? null : queryParams().get(QueryParams.CONTINUATION_TOKEN);
    final String delimiter = queryParams().containsKey(QueryParams.DELIMITER) ?
        queryParams().get(QueryParams.DELIMITER) : null;
    final String encodingType = queryParams().get(QueryParams.ENCODING_TYPE);
    final String marker = getListMarker();
    int maxKeys = queryParams().getInt(QueryParams.MAX_KEYS, 1000);
    String prefix = queryParams().get(QueryParams.PREFIX, "");
    String startAfter = isListObjectVersions() ? null : queryParams().get(QueryParams.START_AFTER);
    boolean includeOwner = shouldIncludeOwnerInListResponse();
    Iterator<? extends OzoneKey> ozoneKeyIterator = null;
    // AWS S3 treats an empty continuation-token as no token: list from the
    // start and echo the empty token back (see setContinueToken below).
    ContinueToken decodedToken = (continueToken == null || continueToken.isEmpty())
        ? null : ContinueToken.decodeFromString(continueToken);
    OzoneBucket bucket = null;

    try {
      maxKeys = validateMaxKeys(maxKeys);

      // Assign marker to startAfter. for the compatibility of aws api v1
      if (startAfter == null && marker != null) {
        startAfter = marker;
      }

      // If continuation token and start after both are provided, then we
      // ignore start After
      String prevKey = decodedToken != null ? decodedToken.getLastKey() : startAfter;

      bucket = context.getBucket(bucketName);
      S3Owner.verifyBucketOwnerCondition(getHeaders(), bucketName, bucket.getOwner());

      boolean shallow = listKeysShallowEnabled && OZONE_URI_DELIMITER.equals(delimiter);
      ozoneKeyIterator = bucket.listKeys(prefix, prevKey, shallow);
    } catch (OMException ex) {
      getMetrics().updateGetBucketFailureStats(context.getStartNanos());
      handleOMException(ex, bucketName, prefix);
    } catch (Exception ex) {
      getMetrics().updateGetBucketFailureStats(context.getStartNanos());
      throw ex;
    }

    // The valid encodingType Values is "url"
    if (encodingType != null && !encodingType.equals(ENCODING_TYPE)) {
      throw S3ErrorTable.newError(S3ErrorTable.INVALID_ARGUMENT, encodingType);
    }
    // If you specify the encoding-type request parameter,should return
    // encoded key name values in the following response elements: Delimiter, Prefix, Key, and StartAfter
    //
    // For detail refer:
    // https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html#AmazonS3-ListObjectsV2-response-EncodingType
    ListObjectResponse response = new ListObjectResponse();
    // AWS omits Delimiter from the response when the client passes delimiter= or does not specify delimiter at all.
    if (StringUtils.isNotEmpty(delimiter)) {
      response.setDelimiter(EncodingTypeObject.createNullable(delimiter, encodingType));
    }
    response.setName(bucketName);
    response.setPrefix(EncodingTypeObject.createNullable(prefix, encodingType));
    response.setMarker(marker == null ? "" : marker);
    response.setMaxKeys(maxKeys);
    response.setEncodingType(encodingType);
    response.setTruncated(false);
    response.setContinueToken(continueToken);
    response.setStartAfter(EncodingTypeObject.createNullable(startAfter, encodingType));

    String prevDir = getPreviousDirectory(decodedToken, prefix, delimiter);
    String lastKey = null;
    int count = 0;
    if (maxKeys > 0) {
      try {
        while (ozoneKeyIterator != null && ozoneKeyIterator.hasNext()) {
          OzoneKey next = ozoneKeyIterator.next();
          if (StringUtils.isNotEmpty(prefix) && !next.getName().startsWith(prefix)) {
            continue;
          }
          if (startAfter != null && count == 0 && Objects.equals(startAfter, next.getName())) {
            continue;
          }
          String relativeKeyName = next.getName().substring(prefix.length());

          if (!StringUtils.isEmpty(delimiter)) {
            int delimiterIndex = relativeKeyName.indexOf(delimiter);
            if (delimiterIndex >= 0) {
              // means key has multiple delimiters in its value.
              // ex: dir/dir1/dir2, where delimiter is "/" and prefix is dir/
              // Keys that equal prefix + delimiter (ex: dir/ with prefix dir and
              // delimiter /) also hit this branch and become a common prefix.
              String dirName = relativeKeyName.substring(0, delimiterIndex);
              if (!dirName.equals(prevDir)) {
                prevDir = dirName;
                String commonPrefix = prefix + dirName + delimiter;
                // AWS omits common prefixes at or before start-after; startAfter also holds marker and key-marker.
                if (StringUtils.startsWith(startAfter, commonPrefix)) {
                  continue;
                }
                response.addPrefix(EncodingTypeObject.createNullable(commonPrefix, encodingType));
                count++;
              }
            } else {
              // means our key is matched with prefix if prefix is given and it
              // does not have any common prefix.
              addKey(response, next, includeOwner);
              count++;
            }
          } else {
            // means our key is matched with prefix if prefix is given and it
            // does not have any common prefix.
            addKey(response, next, includeOwner);
            count++;
          }

          if (count == maxKeys) {
            lastKey = next.getName();
            break;
          }
        }
      } catch (RuntimeException ex) {
        handleRuntimeException(ex, context, bucketName, prefix);
      }
    }

    response.setKeyCount(count);

    if (count < maxKeys) {
      response.setTruncated(false);
    } else if (ozoneKeyIterator.hasNext() && lastKey != null) {
      response.setTruncated(true);
      ContinueToken nextToken = new ContinueToken(lastKey, prevDir);
      response.setNextToken(nextToken.encodeToString());
      // Set nextMarker to be lastKey. for the compatibility of aws api v1
      response.setNextMarker(lastKey);
    } else {
      response.setTruncated(false);
    }

    int keyCount = response.getCommonPrefixes().size() + response.getContents().size();
    long opLatencyNs = getMetrics().updateGetBucketSuccessStats(context.getStartNanos());
    getMetrics().incListKeyCount(keyCount);
    context.getPerf().appendCount(keyCount);
    context.getPerf().appendOpLatencyNanos(opLatencyNs);
    response.setKeyCount(keyCount);
    return Response.ok(toListResult(response)).build();
  }

  private static String getPreviousDirectory(ContinueToken token, String prefix, String delimiter) {
    if (token == null) {
      return null;
    }
    // The token encodes an empty directory name as null. Recover it from the last key.
    if (token.getLastDir() == null && StringUtils.isNotEmpty(delimiter)
        && token.getLastKey().startsWith(prefix + delimiter)) {
      return "";
    }
    return token.getLastDir();
  }

  private boolean isListObjectVersions() {
    return queryParams().get(QueryParams.VERSIONS) != null;
  }

  /** ListObjectVersions lists the same keys as ListObjects (V1), but paginates with key-marker instead of marker. */
  private String getListMarker() throws OS3Exception {
    if (!isListObjectVersions()) {
      return queryParams().get(QueryParams.MARKER);
    }
    final String keyMarker = queryParams().get(QueryParams.KEY_MARKER);
    final String versionIdMarker = queryParams().get(QueryParams.VERSION_ID_MARKER);
    if (StringUtils.isNotEmpty(versionIdMarker)) {
      if (StringUtils.isEmpty(keyMarker)) {
        throw newError(S3ErrorTable.INVALID_ARGUMENT, "A version-id marker cannot be specified without a key marker");
      }
      if (isUnsupportedVersionId(versionIdMarker)) {
        throw newError(S3ErrorTable.NOT_IMPLEMENTED, versionIdMarker);
      }
    }
    return keyMarker;
  }

  private Object toListResult(ListObjectResponse response) {
    return isListObjectVersions()
        ? ListVersionsResult.of(response, queryParams().get(QueryParams.VERSION_ID_MARKER)) : response;
  }

  private int validateMaxKeys(int maxKeys) throws OS3Exception {
    if (maxKeys < 0) {
      throw newError(S3ErrorTable.INVALID_ARGUMENT, "maxKeys must be >= 0");
    }

    return Math.min(maxKeys, maxKeysLimit);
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

    if (request.getObjects() != null
        && request.getObjects().size() > S3Consts.S3_DELETE_OBJECTS_MAX_KEYS) {
      throw newError(S3ErrorTable.MALFORMED_XML, bucketName);
    }

    // Only the null version can be deleted; ignoring any other VersionId would delete the current object instead.
    if (request.getObjects() != null
        && request.getObjects().stream().anyMatch(o -> isUnsupportedVersionId(o.getVersionId()))) {
      throw newError(S3ErrorTable.NOT_IMPLEMENTED, bucketName);
    }

    // A blank ETag cannot match any object; ignoring it would delete the object without the check the client wants.
    if (request.getObjects() != null
        && request.getObjects().stream().anyMatch(o -> o.getETag() != null && StringUtils.isBlank(o.getETag()))) {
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
    List<String> deleteKeys = new ArrayList<>();
    List<String> failedDeletes = new ArrayList<>();

    if (request.getObjects() != null) {
      Map<String, ErrorInfo> undeletedKeyResultMap;
      for (DeleteObject keyToDelete : request.getObjects()) {
        deleteKeys.add(keyToDelete.getKey());
      }
      long startNanos = context.getStartNanos();
      int handledKeys = 0;
      try {
        S3Owner.verifyBucketOwnerCondition(getHeaders(), bucketName, bucket.getOwner());
        if (request.hasDeletePrecondition()) {
          String volumeName = bucket.getVolumeName();
          for (DeleteObject keyToDelete : request.getObjects()) {
            deleteSingleObject(volumeName, bucketName, keyToDelete, result, request.isQuiet(), failedDeletes);
            handledKeys++;
          }
        } else {
          undeletedKeyResultMap = deleteNonRecursively(bucket, deleteKeys);
          for (DeleteObject d : request.getObjects()) {
            ErrorInfo error = undeletedKeyResultMap.get(d.getKey());
            boolean deleted = error == null ||
                // if the key is not found, it is assumed to be successfully deleted
                ResultCodes.KEY_NOT_FOUND.name().equals(error.getCode()) ||
                // S3 has no directories, so a key that names a non-empty FSO directory is not an object to delete
                ResultCodes.DIRECTORY_NOT_EMPTY.name().equals(error.getCode());
            if (deleted) {
              if (!request.isQuiet()) {
                DeletedObject deletedObject = new DeletedObject(d.getKey());
                deletedObject.setVersionId(d.getVersionId());
                result.addDeleted(deletedObject);
              }
            } else {
              failedDeletes.add(d.getKey());
              Error deleteError = new Error(d.getKey(), error.getCode(), error.getMessage());
              deleteError.setVersionId(d.getVersionId());
              result.addError(deleteError);
            }
          }
        }
        getMetrics().updateDeleteKeySuccessStats(startNanos);
      } catch (IOException ex) {
        getMetrics().updateDeleteKeyFailureStats(startNanos);
        // Keys deleted one by one before the failure already have their own result. The rest were not deleted;
        // that is every key when the batch delete fails as a whole.
        failedDeletes.addAll(deleteKeys.subList(handledKeys, deleteKeys.size()));
        final OMException omEx = (OMException) HddsClientUtils.containsException(ex, OMException.class);
        if (omEx != null) {
          auditMultiDeleteFailure(context, failedDeletes, omEx);
          throw newError(bucketName, omEx);
        }
        LOG.error("Delete key failed: {}", ex.getMessage());
        result.addError(
            new Error("ALL", "InternalError",
                ex.getMessage()));
      }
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

  /**
   * Deletes the keys, but never a non-empty directory of an FSO bucket. DeleteKeys of an OzoneManager that does not
   * support the non-recursive request would delete such a directory with everything under it, so the keys of an FSO
   * bucket are then deleted one by one, as before HDDS-10572.
   *
   * @return key name to error for each key that could not be deleted
   */
  private Map<String, ErrorInfo> deleteNonRecursively(OzoneBucket bucket, List<String> keys) throws IOException {
    if (OzoneManagerVersion.NON_RECURSIVE_DELETE_KEYS.isSupportedBy(getClientProtocol().getOmVersion())) {
      return bucket.deleteKeys(keys, true, false);
    }
    if (!bucket.getBucketLayout().isFileSystemOptimized()) {
      // Only FSO buckets have directories.
      return bucket.deleteKeys(keys, true);
    }
    final Map<String, ErrorInfo> errors = new HashMap<>();
    for (String key : keys) {
      try {
        bucket.deleteKey(key);
      } catch (OMException e) {
        errors.put(key, new ErrorInfo(e.getResult().name(), e.getMessage()));
      }
    }
    return errors;
  }

  private void validateDeleteContentMD5(String bucketName, MultiDeleteRequest request) throws OS3Exception {
    String clientContentMD5 = getHeaders().getHeaderString(S3Consts.CHECKSUM_HEADER);
    if (clientContentMD5 != null) {
      S3Utils.validateContentMD5(clientContentMD5, request.getBodyContentMD5(), bucketName);
    }
  }

  private void deleteSingleObject(String volumeName, String bucketName,
      DeleteObject deleteObject, MultiDeleteResponse result, boolean quiet,
      List<String> failedDeletes) throws IOException {
    String key = deleteObject.getKey();
    S3ConditionalRequest.DeleteCondition deleteCondition =
        S3ConditionalRequest.parseDeleteCondition(deleteObject.getETag());
    try {
      getClientProtocol().deleteKey(volumeName, bucketName, key, false, deleteCondition.getExpectedETag());
    } catch (OMException ex) {
      ResultCodes code = ex.getResult();
      if (code == ResultCodes.ETAG_MISMATCH || code == ResultCodes.ETAG_NOT_AVAILABLE
          || (code == ResultCodes.KEY_NOT_FOUND && deleteCondition.hasIfMatch())) {
        addError(result, deleteObject, S3ErrorTable.PRECOND_FAILED.getCode(),
            S3ErrorTable.PRECOND_FAILED.getErrorMessage());
        failedDeletes.add(key);
        return;
      }
      // As in DeleteObject, a missing key and a non-empty directory (PREFIX layout) are not errors.
      if (code != ResultCodes.KEY_NOT_FOUND && code != ResultCodes.DIRECTORY_NOT_EMPTY) {
        addError(result, deleteObject, S3ErrorTable.translateResultCode(ex).getCode(), ex.getMessage());
        failedDeletes.add(key);
        return;
      }
    }
    if (!quiet) {
      DeletedObject deletedObject = new DeletedObject(key);
      deletedObject.setVersionId(deleteObject.getVersionId());
      result.addDeleted(deletedObject);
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

  private void addKey(ListObjectResponse response, OzoneKey next, boolean includeOwner) {
    KeyMetadata keyMetadata = new KeyMetadata();
    keyMetadata.setKey(EncodingTypeObject.createNullable(next.getName(),
        response.getEncodingType()));
    keyMetadata.setSize(next.getDataSize());
    String eTag = next.getMetadata().get(ETAG);
    if (eTag != null) {
      keyMetadata.setETag(wrapInQuotes(eTag));
    }
    keyMetadata.setStorageClass(S3StorageType.fromReplicationConfig(
        next.getReplicationConfig()).toString());
    keyMetadata.setLastModified(next.getModificationTime());
    if (includeOwner) {
      keyMetadata.setOwner(S3Owner.of(next.getOwner()));
    }
    response.addKey(keyMetadata);
  }

  @Override
  protected void init() {
    listKeysShallowEnabled = getOzoneConfiguration().getBoolean(
        OZONE_S3G_LIST_KEYS_SHALLOW_ENABLED,
        OZONE_S3G_LIST_KEYS_SHALLOW_ENABLED_DEFAULT);
    maxKeysLimit = getOzoneConfiguration().getInt(
        OZONE_S3G_LIST_MAX_KEYS_LIMIT,
        OZONE_S3G_LIST_MAX_KEYS_LIMIT_DEFAULT);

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

  private void handleOMException(OMException ex, String bucketName, String prefix) throws OMException {
    if (isExpiredToken(ex)) {
      throw newError(S3ErrorTable.EXPIRED_TOKEN, bucketName, ex);
    } else if (isAccessDenied(ex)) {
      throw newError(S3ErrorTable.ACCESS_DENIED, bucketName, ex);
    } else if (ex.getResult() == ResultCodes.FILE_NOT_FOUND) {
      // File not found, continue and send normal response with 0 keyCount
      LOG.debug("Key Not found prefix: {}", prefix);
    } else {
      throw ex;
    }
  }

  private void handleRuntimeException(RuntimeException ex, S3RequestContext context, String bucketName, String prefix)
      throws OMException {
    getMetrics().updateGetBucketFailureStats(context.getStartNanos());
    if (ex.getCause() instanceof OMException) {
      final OMException omException = (OMException) ex.getCause();
      if (omException.getResult() == ResultCodes.FILE_NOT_FOUND) {
        throw ex;
      }
      handleOMException(omException, bucketName, prefix);
    } else {
      throw ex;
    }
  }

  private boolean shouldIncludeOwnerInListResponse() {
    int listType = queryParams().getInt(QueryParams.LIST_TYPE, 1);
    boolean fetchOwner = queryParams().getBoolean(QueryParams.FETCH_OWNER, false);
    return isListObjectVersions() || listType != 2 || fetchOwner;
  }
}
