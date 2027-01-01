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
import static org.apache.hadoop.ozone.s3.endpoint.EndpointBase.isAccessDenied;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointBase.isUnsupportedVersionId;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.ENCODING_TYPE;
import static org.apache.hadoop.ozone.s3.util.S3Utils.wrapInQuotes;

import java.io.IOException;
import java.util.Iterator;
import java.util.Objects;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.s3.commontypes.EncodingTypeObject;
import org.apache.hadoop.ozone.s3.commontypes.KeyMetadata;
import org.apache.hadoop.ozone.s3.commontypes.RequestParameters;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.ContinueToken;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.hadoop.ozone.s3.util.S3StorageType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles ListObjects, ListObjectsV2 and ListObjectVersions requests.
 */
final class BucketListing {

  private static final Logger LOG = LoggerFactory.getLogger(BucketListing.class);

  private final EndpointBase endpoint;
  private final S3RequestContext context;
  private final String bucketName;
  private final RequestParameters queryParams;
  private final boolean listKeysShallowEnabled;
  private final int maxKeysLimit;
  private final String continueToken;
  private final String delimiter;
  private final String encodingType;
  private final String marker;
  private final String prefix;
  private final String startAfter;
  private final boolean includeOwner;
  private final ContinueToken decodedToken;
  private int maxKeys;

  private BucketListing(EndpointBase endpoint, S3RequestContext context, String bucketName) throws OS3Exception {
    this.endpoint = endpoint;
    this.context = context;
    this.bucketName = bucketName;
    this.queryParams = endpoint.queryParams();
    this.listKeysShallowEnabled = endpoint.getOzoneConfiguration().getBoolean(
        OZONE_S3G_LIST_KEYS_SHALLOW_ENABLED,
        OZONE_S3G_LIST_KEYS_SHALLOW_ENABLED_DEFAULT);
    this.maxKeysLimit = endpoint.getOzoneConfiguration().getInt(
        OZONE_S3G_LIST_MAX_KEYS_LIMIT,
        OZONE_S3G_LIST_MAX_KEYS_LIMIT_DEFAULT);

    this.continueToken = isListObjectVersions() ? null : queryParams.get(QueryParams.CONTINUATION_TOKEN);
    this.delimiter = queryParams.containsKey(QueryParams.DELIMITER) ? queryParams.get(QueryParams.DELIMITER) : null;
    this.encodingType = queryParams.get(QueryParams.ENCODING_TYPE);
    this.marker = getListMarker();
    this.maxKeys = queryParams.getInt(QueryParams.MAX_KEYS, 1000);
    this.prefix = queryParams.get(QueryParams.PREFIX, "");
    final String requestedStartAfter = isListObjectVersions() ? null : queryParams.get(QueryParams.START_AFTER);
    // Assign marker to startAfter. for the compatibility of aws api v1
    this.startAfter = requestedStartAfter == null ? marker : requestedStartAfter;
    this.includeOwner = shouldIncludeOwnerInListResponse();
    // AWS S3 treats an empty continuation-token as no token: list from the
    // start and echo the empty token back (see setContinueToken below).
    this.decodedToken = (continueToken == null || continueToken.isEmpty())
        ? null : ContinueToken.decodeFromString(continueToken);
  }

  static Response list(EndpointBase endpoint, S3RequestContext context, String bucketName)
      throws IOException, OS3Exception {
    // Set the action before parsing the request, so that invalid parameters are also audited as ListObjectVersions.
    if (endpoint.queryParams().get(QueryParams.VERSIONS) != null) {
      context.setAction(S3GAction.LIST_OBJECT_VERSIONS);
    }
    return new BucketListing(endpoint, context, bucketName).execute();
  }

  private Response execute() throws IOException, OS3Exception {
    final Iterator<? extends OzoneKey> ozoneKeyIterator = listKeys();

    // The valid encodingType Values is "url"
    if (encodingType != null && !encodingType.equals(ENCODING_TYPE)) {
      throw S3ErrorTable.newError(S3ErrorTable.INVALID_ARGUMENT, encodingType);
    }

    final ListObjectResponse response = newListObjectResponse();
    addEntries(response, ozoneKeyIterator);

    int keyCount = response.getCommonPrefixes().size() + response.getContents().size();
    long opLatencyNs = endpoint.getMetrics().updateGetBucketSuccessStats(context.getStartNanos());
    endpoint.getMetrics().incListKeyCount(keyCount);
    context.getPerf().appendCount(keyCount);
    context.getPerf().appendOpLatencyNanos(opLatencyNs);
    response.setKeyCount(keyCount);
    return Response.ok(toListResult(response)).build();
  }

  /** Returns null if the result is empty because OM reported FILE_NOT_FOUND. */
  private Iterator<? extends OzoneKey> listKeys() throws IOException, OS3Exception {
    try {
      validateMaxKeys();

      // If continuation token and start after both are provided, then we
      // ignore start After
      String prevKey = decodedToken != null ? decodedToken.getLastKey() : startAfter;

      OzoneBucket bucket = context.getBucket(bucketName);
      S3Owner.verifyBucketOwnerCondition(endpoint.getHeaders(), bucketName, bucket.getOwner());

      boolean shallow = listKeysShallowEnabled && OZONE_URI_DELIMITER.equals(delimiter);
      return bucket.listKeys(prefix, prevKey, shallow);
    } catch (OMException ex) {
      endpoint.getMetrics().updateGetBucketFailureStats(context.getStartNanos());
      handleOMException(ex);
      return null;
    } catch (Exception ex) {
      endpoint.getMetrics().updateGetBucketFailureStats(context.getStartNanos());
      throw ex;
    }
  }

  private ListObjectResponse newListObjectResponse() {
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
    return response;
  }

  private void addEntries(ListObjectResponse response, Iterator<? extends OzoneKey> ozoneKeyIterator)
      throws OMException {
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
              addKey(response, next);
              count++;
            }
          } else {
            // means our key is matched with prefix if prefix is given and it
            // does not have any common prefix.
            addKey(response, next);
            count++;
          }

          if (count == maxKeys) {
            lastKey = next.getName();
            break;
          }
        }
      } catch (RuntimeException ex) {
        handleRuntimeException(ex);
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
    return queryParams.get(QueryParams.VERSIONS) != null;
  }

  /** ListObjectVersions lists the same keys as ListObjects (V1), but paginates with key-marker instead of marker. */
  private String getListMarker() throws OS3Exception {
    if (!isListObjectVersions()) {
      return queryParams.get(QueryParams.MARKER);
    }
    final String keyMarker = queryParams.get(QueryParams.KEY_MARKER);
    final String versionIdMarker = queryParams.get(QueryParams.VERSION_ID_MARKER);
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
        ? ListVersionsResult.of(response, queryParams.get(QueryParams.VERSION_ID_MARKER)) : response;
  }

  private void validateMaxKeys() throws OS3Exception {
    if (maxKeys < 0) {
      throw newError(S3ErrorTable.INVALID_ARGUMENT, "maxKeys must be >= 0");
    }

    maxKeys = Math.min(maxKeys, maxKeysLimit);
  }

  private void addKey(ListObjectResponse response, OzoneKey next) {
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

  private void handleOMException(OMException ex) throws OMException {
    if (endpoint.isExpiredToken(ex)) {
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

  private void handleRuntimeException(RuntimeException ex) throws OMException {
    endpoint.getMetrics().updateGetBucketFailureStats(context.getStartNanos());
    if (ex.getCause() instanceof OMException) {
      final OMException omException = (OMException) ex.getCause();
      if (omException.getResult() == ResultCodes.FILE_NOT_FOUND) {
        throw ex;
      }
      handleOMException(omException);
    } else {
      throw ex;
    }
  }

  private boolean shouldIncludeOwnerInListResponse() {
    int listType = queryParams.getInt(QueryParams.LIST_TYPE, 1);
    boolean fetchOwner = queryParams.getBoolean(QueryParams.FETCH_OWNER, false);
    return isListObjectVersions() || listType != 2 || fetchOwner;
  }
}
