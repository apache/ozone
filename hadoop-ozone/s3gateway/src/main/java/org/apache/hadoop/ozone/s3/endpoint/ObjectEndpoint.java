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

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType.EC;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_FSO_DIRECTORY_CREATION_ENABLED;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_FSO_DIRECTORY_CREATION_ENABLED_DEFAULT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_PART_ORDER;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_UPLOAD;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PRECOND_FAILED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.ABORT_DATE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.ABORT_RULE_ID_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.ACCEPT_RANGE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CONTENT_RANGE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.COPY_SOURCE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.COPY_SOURCE_HEADER_RANGE;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CUSTOM_METADATA_COPY_DIRECTIVE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CopyDirective;
import static org.apache.hadoop.ozone.s3.util.S3Consts.DECODED_CONTENT_LENGTH_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPIRATION_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.MP_PARTS_COUNT;
import static org.apache.hadoop.ozone.s3.util.S3Consts.RANGE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.RANGE_HEADER_MATCH_PATTERN;
import static org.apache.hadoop.ozone.s3.util.S3Consts.RANGE_HEADER_SUPPORTED_UNIT;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STORAGE_CLASS_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_COUNT_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_DIRECTIVE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Utils.normalizeContentEncoding;
import static org.apache.hadoop.ozone.s3.util.S3Utils.stripQuotes;
import static org.apache.hadoop.ozone.s3.util.S3Utils.validateSignatureHeader;
import static org.apache.hadoop.ozone.s3.util.S3Utils.wrapInQuotes;

import com.google.common.collect.ImmutableMap;
import jakarta.annotation.Nullable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UnsupportedEncodingException;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import javax.ws.rs.Consumes;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.HEAD;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.ResponseBuilder;
import javax.ws.rs.core.Response.Status;
import javax.ws.rs.core.StreamingOutput;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.scm.client.HddsClientUtils;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.AuditLogger.PerformanceStringBuilder;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.client.OzoneKeyDetails;
import org.apache.hadoop.ozone.client.S3KeyReadResult;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.OmConfig;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.LifecycleAbortInfo;
import org.apache.hadoop.ozone.om.helpers.LifecycleExpirationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyCommitInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmMultipartCommitUploadPartInfo;
import org.apache.hadoop.ozone.om.helpers.OmMultipartInfo;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadCompleteInfo;
import org.apache.hadoop.ozone.s3.HeaderPreprocessor;
import org.apache.hadoop.ozone.s3.MultiDigestInputStream;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.RFC1123Util;
import org.apache.hadoop.ozone.s3.util.RangeHeader;
import org.apache.hadoop.ozone.s3.util.RangeHeaderParserUtil;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.hadoop.ozone.s3.util.S3ContentSha256Type;
import org.apache.hadoop.ozone.s3.util.S3StorageType;
import org.apache.hadoop.ozone.s3.util.S3Utils;
import org.apache.hadoop.util.Time;
import org.apache.http.HttpStatus;
import org.apache.ratis.util.function.CheckedRunnable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Key level rest endpoints.
 */
@Path("/{bucket}/{path:.+}")
public class ObjectEndpoint extends ObjectOperationHandler {

  private static final String BUCKET = "bucket";
  private static final String PATH = "path";
  // Default Content-Type for objects stored without one, matching S3.
  private static final String DEFAULT_CONTENT_TYPE = "binary/octet-stream";
  // Content-Type of FSO directory keys, the marker clients use to recognize directories.
  private static final String DIRECTORY_CONTENT_TYPE = "application/x-directory";

  private static final Logger LOG =
      LoggerFactory.getLogger(ObjectEndpoint.class);

  private ObjectOperationHandler handler;

  /*FOR the feature Overriding Response Header
  https://docs.aws.amazon.com/de_de/AmazonS3/latest/API/API_GetObject.html */
  private final Map<String, String> overrideQueryParameter;

  public ObjectEndpoint() {
    overrideQueryParameter = ImmutableMap.<String, String>builder()
        .put(HttpHeaders.CONTENT_LANGUAGE, "response-content-language")
        .put(HttpHeaders.EXPIRES, "response-expires")
        .put(HttpHeaders.CACHE_CONTROL, "response-cache-control")
        .put(HttpHeaders.CONTENT_DISPOSITION, "response-content-disposition")
        .put(HttpHeaders.CONTENT_ENCODING, "response-content-encoding")
        .build();
  }

  @Override
  protected void init() {
    super.init();
    ObjectOperationHandler chain = ObjectOperationHandlerChain.newBuilder(this)
        .add(new ObjectGetTorrentHandler())
        .add(new ObjectAclHandler())
        .add(new ObjectTaggingHandler())
        .add(new ObjectAttributesHandler())
        .add(new MultipartKeyHandler())
        .add(new ObjectOperationNotImplementedHandler())
        .add(this)
        .build();
    handler = new AuditingObjectOperationHandler(chain);
  }

  /**
   * Rest endpoint to upload object to a bucket.
   * <p>
   * See: https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectPUT.html for
   * more details.
   */
  @PUT
  public Response put(
      @PathParam(BUCKET) String bucketName,
      @PathParam(PATH) String keyPath,
      final InputStream body
  ) throws IOException, OS3Exception {
    ObjectRequestContext context = new ObjectRequestContext(S3GAction.CREATE_KEY, bucketName);
    try {
      return handler.handlePutRequest(context, keyPath, body);
    } catch (OMException ex) {
      if (ex.getResult() == ResultCodes.NOT_A_FILE) {
        OS3Exception os3Exception = newError(INVALID_REQUEST, keyPath, ex);
        os3Exception.setErrorMessage("An error occurred (InvalidRequest) " +
            "when calling the PutObject/MPU PartUpload operation: " +
            OmConfig.Keys.ENABLE_FILESYSTEM_PATHS + " is enabled Keys are" +
            " considered as Unix Paths. Path has Violated FS Semantics " +
            "which caused put operation to fail.");
        throw os3Exception;
      }

      throw newError(bucketName, keyPath, ex);
    }
  }

  @Override
  @SuppressWarnings("checkstyle:MethodLength")
  Response handlePutRequest(ObjectRequestContext context, String keyPath, InputStream body) throws IOException {
    final String uploadID = queryParams().get(QueryParams.UPLOAD_ID);

    final String bucketName = context.getBucketName();
    final PerformanceStringBuilder perf = context.getPerf();
    final long startNanos = context.getStartNanos();

    String copyHeader = null;
    MultiDigestInputStream multiDigestInputStream = null;
    try {
      OzoneBucket bucket = context.getBucket();
      final Map<String, String> sseHeaders = ServerSideEncryption.checkWrite(getHeaders(), bucket, keyPath);
      final String lengthHeader = getHeaders().getHeaderString(HttpHeaders.CONTENT_LENGTH);
      long length = lengthHeader != null ? Long.parseLong(lengthHeader) : 0;

      if (uploadID != null && !uploadID.equals("")) {
        if (getHeaders().getHeaderString(COPY_SOURCE_HEADER) == null) {
          context.setAction(S3GAction.CREATE_MULTIPART_KEY);
        } else {
          context.setAction(S3GAction.CREATE_MULTIPART_KEY_BY_COPY);
        }
        // If uploadID is specified, it is a request for upload part
        return ServerSideEncryption.withHeaders(createMultipartKey(bucket, keyPath, length,
            body, perf), sseHeaders);
      }

      copyHeader = getHeaders().getHeaderString(COPY_SOURCE_HEADER);

      ReplicationConfig replicationConfig = getReplicationConfig(bucket);

      boolean enableEC = false;
      if ((replicationConfig != null &&
          replicationConfig.getReplicationType() == EC) ||
          bucket.getReplicationConfig() instanceof ECReplicationConfig) {
        enableEC = true;
      }

      if (copyHeader != null) {
        //Copy object, as copy source available.
        context.setAction(S3GAction.COPY_OBJECT);
        CopyObjectResponse copyObjectResponse = copyObject(bucket, keyPath, replicationConfig, sseHeaders, perf);
        return ServerSideEncryption.withHeaders(Response.status(Status.OK).entity(copyObjectResponse).header(
            "Connection", "close").build(), sseHeaders);
      }

      boolean canCreateDirectory = getOzoneConfiguration()
          .getBoolean(OZONE_S3G_FSO_DIRECTORY_CREATION_ENABLED,
              OZONE_S3G_FSO_DIRECTORY_CREATION_ENABLED_DEFAULT) &&
          bucket.getBucketLayout() == BucketLayout.FILE_SYSTEM_OPTIMIZED;

      String amzDecodedLength =
          getHeaders().getHeaderString(S3Consts.DECODED_CONTENT_LENGTH_HEADER);
      String amzContentSha256 = getHeaders().getHeaderString(S3Consts.X_AMZ_CONTENT_SHA256);
      S3ContentSha256Type payloadType = S3ContentSha256Type.fromHeaderValue(amzContentSha256);
      boolean useDecodedLength = amzDecodedLength != null && payloadType.isStreaming();
      boolean isEmptyPayload = useDecodedLength ? Long.parseLong(amzDecodedLength) == 0 : length == 0;
      if (canCreateDirectory &&
          isEmptyPayload &&
          StringUtils.endsWith(keyPath, "/")
      ) {
        context.setAction(S3GAction.CREATE_DIRECTORY);
        if (payloadType == S3ContentSha256Type.STREAMING_UNSIGNED_PAYLOAD_TRAILER
            || payloadType == S3ContentSha256Type.STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER
            || payloadType.isEcdsaSignedStreaming()) {
          // Reject unsupported payloads and verify trailer framing and checksum without a chunk signing key.
          S3ChunkInputStreamInfo info = getS3ChunkInputStreamInfo(body, length, amzDecodedLength, keyPath, false);
          multiDigestInputStream = info.getMultiDigestInputStream();
          validateContentLength(info.getEffectiveLength(), 0, keyPath).run();
          S3ObjectWriteGuard.verifyChunksComplete(multiDigestInputStream);
        }
        getClientProtocol()
            .createDirectory(bucket.getVolumeName(), bucketName, keyPath);
        long metadataLatencyNs =
            getMetrics().updatePutKeyMetadataStats(startNanos);
        perf.appendMetaLatencyNanos(metadataLatencyNs);
        return ServerSideEncryption.withHeaders(Response.ok().status(HttpStatus.SC_OK).build(), sseHeaders);
      }

      S3ConditionalRequest.WriteConditions writeConditions =
          S3ConditionalRequest.parseWriteConditions(getHeaders(), keyPath);

      // Normal put object
      S3ChunkInputStreamInfo chunkInputStreamInfo = getS3ChunkInputStreamInfo(body,
          length, amzDecodedLength, keyPath);
      multiDigestInputStream = chunkInputStreamInfo.getMultiDigestInputStream();
      length = chunkInputStreamInfo.getEffectiveLength();
      final boolean wantDerivedKey = chunkInputStreamInfo.isChunkSignatureVerificationRequired();

      Map<String, String> customMetadata =
          getCustomMetadataFromHeaders(getHeaders().getRequestHeaders());
      putContentType(customMetadata);
      putStandardObjectHeaders(customMetadata);
      ServerSideEncryption.putAlgorithm(customMetadata, sseHeaders);
      Map<String, String> tags = getTaggingFromHeaders(getHeaders());

      long putLength;
      final String md5Hash;
      final Optional<LifecycleExpirationInfo> lifecycleExpiration;
      if (isDatastreamEnabled() && !enableEC && length > getDatastreamMinLength()) {
        perf.appendStreamMode();
        PutResult keyWriteResult = ObjectEndpointStreaming
            .put(bucket, keyPath, length, replicationConfig, getChunkSize(),
                customMetadata, tags, multiDigestInputStream, getHeaders(),
                signatureInfo.isSignPayload(), perf, writeConditions,
                wantDerivedKey,
                derivedKey -> attachChunkValidator(chunkInputStreamInfo, keyPath, derivedKey));
        md5Hash = keyWriteResult.getMd5Hash();
        putLength = keyWriteResult.getSize();
        lifecycleExpiration = keyWriteResult.getLifecycleExpiration();
      } else {
        final String amzContentSha256Header =
            validateSignatureHeader(getHeaders(), keyPath, signatureInfo.isSignPayload());
        final long expectedLength = length;
        final OzoneOutputStream keyOutput = openKeyForPut(
            bucket.getVolumeName(), bucketName, keyPath, expectedLength,
            replicationConfig, customMetadata, tags, writeConditions, wantDerivedKey);
        try (S3ObjectWriteGuard output = new S3ObjectWriteGuard(keyOutput, expectedLength, keyPath)) {
          long metadataLatencyNs =
              getMetrics().updatePutKeyMetadataStats(startNanos);
          perf.appendMetaLatencyNanos(metadataLatencyNs);
          output.onKeyOpened(derivedKey -> attachChunkValidator(chunkInputStreamInfo, keyPath, derivedKey));
          putLength = output.copyFrom(multiDigestInputStream, getIOBufferSize(expectedLength));
          md5Hash = Hex.encodeHexString(
                  multiDigestInputStream.getMessageDigest(OzoneConsts.MD5_HASH).digest());
          output.getMetadata().put(OzoneConsts.ETAG, md5Hash);

          String clientContentMD5 = getHeaders().getHeaderString(S3Consts.CHECKSUM_HEADER);
          if (clientContentMD5 != null) {
            CheckedRunnable<IOException> checkContentMD5Hook = () -> {
              S3Utils.validateContentMD5(clientContentMD5, md5Hash, keyPath);
            };
            output.addPreCommit(checkContentMD5Hook);
          }

          output.checkContentSha256(multiDigestInputStream, amzContentSha256Header);
          output.markTransferComplete();
        }
        lifecycleExpiration = keyOutput.getCommitInfo().flatMap(OmKeyCommitInfo::getLifecycleExpiration);
      }
      getMetrics().incPutKeySuccessLength(putLength);
      perf.appendSizeBytes(putLength);
      long opLatencyNs = getMetrics().updateCreateKeySuccessStats(startNanos);
      perf.appendOpLatencyNanos(opLatencyNs);
      ResponseBuilder responseBuilder = Response.ok()
          .header(HttpHeaders.ETAG, wrapInQuotes(md5Hash))
          .status(HttpStatus.SC_OK);
      addExpirationIfAny(responseBuilder, lifecycleExpiration);
      return ServerSideEncryption.withHeaders(responseBuilder.build(), sseHeaders);
    } catch (IOException | RuntimeException ex) {
      if (copyHeader != null) {
        getMetrics().updateCopyObjectFailureStats(startNanos);
      } else {
        getMetrics().updateCreateKeyFailureStats(startNanos);
      }
      throw ex;
    } finally {
      // Reset the thread-local message digest instance in case of exception
      // and MessageDigest#digest is never called
      if (multiDigestInputStream != null) {
        multiDigestInputStream.resetDigests();
      }
    }
  }

  /**
   * Rest endpoint to download object from a bucket, if query param uploadId
   * is specified, request for list parts of a multipart upload key with
   * specific uploadId.
   * <p>
   * See: https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectGET.html
   * https://docs.aws.amazon.com/AmazonS3/latest/API/mpUploadListParts.html
   * for more details.
   */
  @GET
  public Response get(
      @PathParam(BUCKET) String bucketName,
      @PathParam(PATH) String keyPath
  ) throws IOException, OS3Exception {
    ObjectRequestContext context = new ObjectRequestContext(S3GAction.GET_KEY, bucketName);
    try {
      validateObjectKeyUri(keyPath);
      return handler.handleGetRequest(context, keyPath);
    } catch (OMException ex) {
      throw newError(bucketName, keyPath, ex);
    }
  }

  @Override
  Response handleGetRequest(ObjectRequestContext context, String keyPath)
      throws IOException, OS3Exception {

    ServerSideEncryption.rejectCustomerKey(getHeaders(), keyPath);

    final long startNanos = context.getStartNanos();
    final PerformanceStringBuilder perf = context.getPerf();

    try {
      final String bucketName = context.getBucketName();

      context.setAction(S3GAction.GET_KEY);

      String rangeHeaderVal = getHeaders().getHeaderString(RANGE_HEADER);
      final int partNumber = parsePartNumber(rangeHeaderVal, keyPath);

      S3KeyReadResult<OzoneKeyDetails> readResult = (partNumber != 0) ?
          getClientProtocol().getS3KeyDetailsWithExpiration(bucketName, keyPath, partNumber) :
          getClientProtocol().getS3KeyDetailsWithExpiration(bucketName, keyPath);
      OzoneKeyDetails keyDetails = readResult.getKey();

      validateFileKey(keyPath, keyDetails);

      Response conditionalResponse = S3ConditionalRequest.evaluatePreconditions(
          getHeaders(), keyPath, keyDetails, S3ConditionalRequest.PreconditionContext.READ);
      if (conditionalResponse != null) {
        long metadataLatencyNs = getMetrics().updateGetKeyMetadataStats(
            startNanos);
        perf.appendMetaLatencyNanos(metadataLatencyNs);
        long opLatencyNs = getMetrics().updateGetKeySuccessStats(startNanos);
        perf.appendOpLatencyNanos(opLatencyNs);
        return conditionalResponse;
      }

      long length = keyDetails.getDataSize();

      LOG.debug("Data length of the key {} is {}", keyPath, length);

      RangeHeader rangeHeader = null;

      LOG.debug("range Header provided value: {}", rangeHeaderVal);

      if (rangeHeaderVal != null) {
        rangeHeader = RangeHeaderParserUtil.parseRangeHeader(rangeHeaderVal, length);
        LOG.debug("range Header provided: {}", rangeHeader);
        if (rangeHeader.isInValidRange()) {
          throw newError(S3ErrorTable.INVALID_RANGE, rangeHeaderVal);
        }
      }

      ResponseBuilder responseBuilder;

      if (rangeHeaderVal == null || rangeHeader.isReadFull()) {
        StreamingOutput output = dest -> {
          try (OzoneInputStream key = keyDetails.getContent()) {
            long readLength = IOUtils.copy(key, dest, getIOBufferSize(keyDetails.getDataSize()));
            getMetrics().incGetKeySuccessLength(readLength);
            perf.appendSizeBytes(readLength);
          }
          long opLatencyNs = getMetrics().updateGetKeySuccessStats(startNanos);
          perf.appendOpLatencyNanos(opLatencyNs);
        };

        responseBuilder = Response.ok(output)
            .header(HttpHeaders.CONTENT_LENGTH, keyDetails.getDataSize());

      } else {
        long startOffset = rangeHeader.getStartOffset();
        long endOffset = rangeHeader.getEndOffset();
        long copyLength = endOffset - startOffset + 1;

        StreamingOutput output = dest -> {
          try (OzoneInputStream ozoneInputStream = keyDetails.getContent()) {
            byte[] buffer = new byte[getIOBufferSize(copyLength)];
            long readLength;
            if (copyLength <= buffer.length && ozoneInputStream.hasCapability(StreamCapabilities.PREADBYTEBUFFER)) {
              // A positioned read asks the datanode for the range only, without pre-read.
              ozoneInputStream.readFully(startOffset, buffer, 0, (int) copyLength);
              dest.write(buffer, 0, (int) copyLength);
              readLength = copyLength;
            } else {
              ozoneInputStream.seek(startOffset);
              readLength = IOUtils.copyLarge(ozoneInputStream, dest, 0, copyLength, buffer);
            }
            getMetrics().incGetKeySuccessLength(readLength);
            perf.appendSizeBytes(readLength);
          }
          long opLatencyNs = getMetrics().updateGetKeySuccessStats(startNanos);
          perf.appendOpLatencyNanos(opLatencyNs);
        };

        responseBuilder = Response.status(Status.PARTIAL_CONTENT)
            .entity(output)
            .header(HttpHeaders.CONTENT_LENGTH, copyLength);

        String contentRangeVal = RANGE_HEADER_SUPPORTED_UNIT + " " +
            startOffset + "-" + endOffset + "/" + length;
        responseBuilder.header(CONTENT_RANGE_HEADER, contentRangeVal);
      }

      responseBuilder.header(ACCEPT_RANGE_HEADER, RANGE_HEADER_SUPPORTED_UNIT);
      addEntityTagHeader(responseBuilder, keyDetails);
      addStoredObjectHeaders(responseBuilder, keyDetails);

      addLastModifiedDate(responseBuilder, keyDetails);
      addExpirationIfAny(responseBuilder, readResult.getLifecycleExpiration());
      addTagCountIfAny(responseBuilder, keyDetails);
      addCustomMetadataHeaders(responseBuilder, keyDetails);
      ServerSideEncryption.readHeaders(keyDetails).forEach(responseBuilder::header);

      long metadataLatencyNs = getMetrics().updateGetKeyMetadataStats(startNanos);
      perf.appendMetaLatencyNanos(metadataLatencyNs);

      return responseBuilder.build();

    } catch (IOException | RuntimeException ex) {
      getMetrics().updateGetKeyFailureStats(startNanos);
      throw ex;
    }
  }

  private int parsePartNumber(String rangeHeaderVal, String keyPath) {
    if (!queryParams().containsKey(QueryParams.PART_NUMBER)) {
      return 0;
    }

    if (rangeHeaderVal != null) {
      throw newError(INVALID_REQUEST, keyPath)
          .withMessage("Cannot specify both Range header and partNumber query parameter");
    }

    final int partNumber = queryParams().getInt(QueryParams.PART_NUMBER, 0);
    if (partNumber <= 0) {
      throw newError(INVALID_ARGUMENT, String.valueOf(partNumber));
    }
    return partNumber;
  }

  static void addLastModifiedDate(
      ResponseBuilder responseBuilder, OzoneKey key) {

    ZonedDateTime lastModificationTime = key.getModificationTime()
        .atZone(ZoneId.of(OzoneConsts.OZONE_TIME_ZONE));

    responseBuilder
        .header(HttpHeaders.LAST_MODIFIED,
            RFC1123Util.FORMAT.format(lastModificationTime));
  }

  /**
   * Adds the {@code x-amz-expiration} header, e.g. {@code expiry-date="Fri, 27 Nov 2026 00:00:00 GMT",
   * rule-id="rule1"}, if an enabled lifecycle Expiration rule of the bucket applies to the key.
   * As in AWS S3, the rule ID is URL-encoded. The header is omitted if the expiry year has more than four digits,
   * which the RFC 1123 date cannot represent.
   */
  static void addExpirationIfAny(ResponseBuilder responseBuilder, Optional<LifecycleExpirationInfo> expiration) {
    expiration
        .flatMap(ObjectEndpoint::formatExpirationHeader)
        .ifPresent(value -> responseBuilder.header(EXPIRATION_HEADER, value));
  }

  private static Optional<String> formatExpirationHeader(LifecycleExpirationInfo expiration) {
    ZonedDateTime expiryTime = expiration.getExpiryTime().atZone(ZoneId.of(OzoneConsts.OZONE_TIME_ZONE));
    if (expiryTime.getYear() > 9999) {
      return Optional.empty();
    }
    try {
      return Optional.of("expiry-date=\"" + RFC1123Util.FORMAT.format(expiryTime)
          + "\", rule-id=\"" + S3Utils.s3urlEncode(expiration.getRuleId()) + "\"");
    } catch (UnsupportedEncodingException e) {
      throw new IllegalStateException("UTF-8 encoding is not supported", e);
    }
  }

  /**
   * Adds the x-amz-abort-date and x-amz-abort-rule-id headers of a multipart upload that a bucket lifecycle rule
   * aborts. Either both headers are added or none: an abort time after year 9999 cannot be written as an HTTP-date.
   */
  static void addAbortHeadersIfAny(ResponseBuilder responseBuilder, @Nullable LifecycleAbortInfo abortInfo) {
    if (abortInfo == null) {
      return;
    }
    ZonedDateTime abortTime = abortInfo.getAbortTime().atZone(ZoneId.of(OzoneConsts.OZONE_TIME_ZONE));
    if (abortTime.getYear() > 9999) {
      return;
    }
    responseBuilder
        .header(ABORT_DATE_HEADER, RFC1123Util.FORMAT.format(abortTime))
        .header(ABORT_RULE_ID_HEADER, abortInfo.getRuleId());
  }

  /**
   * Store the request's Content-Type (preserved by {@link HeaderPreprocessor}
   * as {@code X-Ozone-Original-Content-Type}) in the key metadata.
   */
  private void putContentType(Map<String, String> metadata) {
    String contentType =
        getHeaders().getHeaderString(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE);
    if (contentType != null) {
      metadata.put(HttpHeaders.CONTENT_TYPE, contentType);
    }
  }

  /**
   * Store standard S3 object headers from the PUT request in key metadata.
   */
  private void putStandardObjectHeaders(Map<String, String> metadata) {
    for (String headerName : overrideQueryParameter.keySet()) {
      String value = getHeaders().getHeaderString(headerName);
      if (HttpHeaders.CONTENT_ENCODING.equals(headerName)) {
        value = normalizeContentEncoding(value);
      }
      if (value != null) {
        metadata.put(headerName, value);
      }
    }
  }

  private void addStoredObjectHeader(ResponseBuilder responseBuilder, OzoneKey key,
      MultivaluedMap<String, String> queryParams, String headerName,
      String responseOverrideParam) {
    String headerValue = queryParams.getFirst(responseOverrideParam);
    if (headerValue == null) {
      headerValue = key.getMetadata().get(headerName);
    }
    if (HttpHeaders.CONTENT_ENCODING.equals(headerName)) {
      headerValue = normalizeContentEncoding(headerValue);
    }
    if (headerValue != null) {
      responseBuilder.header(headerName, headerValue);
    }
  }

  private void addStoredObjectHeaders(ResponseBuilder responseBuilder, OzoneKey key) {
    MultivaluedMap<String, String> queryParams =
        getContext().getUriInfo().getQueryParameters();

    // Content-Type comes from the stored object, not the request header;
    // response-content-type still overrides it.
    String contentType = queryParams.getFirst("response-content-type");
    if (contentType == null) {
      contentType = contentTypeOf(key);
    }
    responseBuilder.header(HttpHeaders.CONTENT_TYPE, contentType);

    for (Map.Entry<String, String> entry : overrideQueryParameter.entrySet()) {
      addStoredObjectHeader(responseBuilder, key, queryParams, entry.getKey(),
          entry.getValue());
    }
  }

  /**
   * Returns {@code application/x-directory} for FSO directory keys, otherwise
   * the object's stored Content-Type, or the default if absent.
   */
  private static String contentTypeOf(OzoneKey key) {
    if (!key.isFile()) {
      return DIRECTORY_CONTENT_TYPE;
    }
    String contentType = key.getMetadata().get(HttpHeaders.CONTENT_TYPE);
    return contentType != null ? contentType : DEFAULT_CONTENT_TYPE;
  }

  static void addTagCountIfAny(
      ResponseBuilder responseBuilder, OzoneKey key) {
    // See x-amz-tagging-count in https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
    // The number of tags, IF ANY, on the object, when you have the relevant
    // permission to read object tags
    if (!key.getTags().isEmpty()) {
      responseBuilder
          .header(TAG_COUNT_HEADER, key.getTags().size());
    }
  }

  /**
   * Guarantees that an S3-originated multipart upload part carries an ETag
   * before it is committed. S3 requires every uploaded part to have an ETag
   * (see UploadPart and CompleteMultipartUpload), and all S3 gateway
   * part-write paths stamp the MD5 of the part as its ETag. This pre-commit
   * check enforces that invariant so no S3 part can be committed without one
   * (e.g. an UploadPartCopy whose source key has no ETag).
   *
   * <p>Note: the Ozone Manager also enforces a mandatory ETag server-side for
   * every committed part (in the split parts-table schema) for ALL clients,
   * not just S3. This gateway-side check is an earlier, S3-native failure so
   * the client gets a clean S3 error instead of an OM INVALID_REQUEST.
   */
  private static void requirePartETag(Map<String, String> metadata)
      throws IOException {
    if (metadata == null
        || StringUtils.isBlank(metadata.get(OzoneConsts.ETAG))) {
      throw new IOException(
          "S3 multipart upload part cannot be committed without an ETag");
    }
  }

  static void addEntityTagHeader(ResponseBuilder responseBuilder, OzoneKey key) {
    String eTag = key.getMetadata().get(OzoneConsts.ETAG);
    if (eTag != null) {
      // Should not return ETag header if the ETag is not set
      // doing so will result in "null" string being returned instead
      // which breaks some AWS SDK implementation
      responseBuilder.header(HttpHeaders.ETAG, wrapInQuotes(eTag));
      String partsCount = extractPartsCount(eTag);
      if (partsCount != null) {
        responseBuilder.header(MP_PARTS_COUNT, partsCount);
      }
    }
  }

  /**
   * Rest endpoint to check existence of an object in a bucket.
   * <p>
   * See: https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectHEAD.html
   * for more details.
   */
  @HEAD
  public Response head(
      @PathParam(BUCKET) String bucketName,
      @PathParam(PATH) String keyPath) throws IOException, OS3Exception {
    ObjectRequestContext context = new ObjectRequestContext(S3GAction.HEAD_KEY, bucketName);
    long startNanos = context.getStartNanos();
    ServerSideEncryption.rejectCustomerKey(getHeaders(), keyPath);

    S3KeyReadResult<OzoneKey> readResult;
    OzoneKey key;
    RangeHeader rangeHeader = null;
    try {
      if (S3Owner.hasBucketOwnershipVerificationConditions(getHeaders())) {
        OzoneBucket bucket = context.getBucket();
        S3Owner.verifyBucketOwnerCondition(getHeaders(), bucketName, bucket.getOwner());
      }
      String rangeHeaderVal = getHeaders().getHeaderString(RANGE_HEADER);
      final int partNumber = parsePartNumber(rangeHeaderVal, keyPath);

      // A partNumber is validated against the object's parts and yields the
      // metadata of that part; an out-of-range part throws InvalidPart.
      readResult = (partNumber != 0) ?
          getClientProtocol().headS3ObjectWithExpiration(bucketName, keyPath, partNumber) :
          getClientProtocol().headS3ObjectWithExpiration(bucketName, keyPath);
      key = readResult.getKey();

      validateFileKey(keyPath, key);
      Response conditionalResponse = S3ConditionalRequest.evaluatePreconditions(
          getHeaders(), keyPath, key, S3ConditionalRequest.PreconditionContext.READ);
      if (conditionalResponse != null) {
        getMetrics().updateHeadKeySuccessStats(startNanos);
        auditReadSuccess(context.getAction());
        return conditionalResponse;
      }

      if (rangeHeaderVal != null) {
        rangeHeader = RangeHeaderParserUtil.parseRangeHeader(rangeHeaderVal, key.getDataSize());
        if (rangeHeader.isInValidRange()) {
          throw newError(S3ErrorTable.INVALID_RANGE, rangeHeaderVal);
        }
      }
    } catch (OMException ex) {
      auditReadFailure(context.getAction(), ex);
      getMetrics().updateHeadKeyFailureStats(startNanos);
      if (ex.getResult() == ResultCodes.KEY_NOT_FOUND) {
        // Just return 404 with no content
        return Response.status(Status.NOT_FOUND).build();
      } else if (isExpiredToken(ex)) {
        throw newError(S3ErrorTable.EXPIRED_TOKEN, keyPath, ex);
      } else if (isAccessDenied(ex)) {
        throw newError(S3ErrorTable.ACCESS_DENIED, keyPath, ex);
      } else if (ex.getResult() == ResultCodes.BUCKET_NOT_FOUND) {
        throw newError(S3ErrorTable.NO_SUCH_BUCKET, bucketName, ex);
      } else {
        throw newError(bucketName, keyPath, ex);
      }
    } catch (Exception ex) {
      auditReadFailure(context.getAction(), ex);
      getMetrics().updateHeadKeyFailureStats(startNanos);
      throw ex;
    }

    S3StorageType s3StorageType = key.getReplicationConfig() == null ?
        S3StorageType.STANDARD :
        S3StorageType.fromReplicationConfig(key.getReplicationConfig());

    ResponseBuilder response;
    if (rangeHeader == null || rangeHeader.isReadFull()) {
      response = Response.ok().status(HttpStatus.SC_OK).header(HttpHeaders.CONTENT_LENGTH, key.getDataSize());
    } else {
      long startOffset = rangeHeader.getStartOffset();
      long endOffset = rangeHeader.getEndOffset();
      String contentRangeVal = RANGE_HEADER_SUPPORTED_UNIT + " " +
          startOffset + "-" + endOffset + "/" + key.getDataSize();
      response = Response.status(Status.PARTIAL_CONTENT)
          .header(HttpHeaders.CONTENT_LENGTH, endOffset - startOffset + 1)
          .header(CONTENT_RANGE_HEADER, contentRangeVal);
    }
    response.header(STORAGE_CLASS_HEADER, s3StorageType.toString())
        .header(ACCEPT_RANGE_HEADER, RANGE_HEADER_SUPPORTED_UNIT);
    addEntityTagHeader(response, key);
    addStoredObjectHeaders(response, key);

    addLastModifiedDate(response, key);
    addExpirationIfAny(response, readResult.getLifecycleExpiration());
    addTagCountIfAny(response, key);
    addCustomMetadataHeaders(response, key);
    ServerSideEncryption.readHeaders(key).forEach(response::header);
    getMetrics().updateHeadKeySuccessStats(startNanos);
    auditReadSuccess(context.getAction());
    return response.build();
  }

  /**
   * Delete a specific object from a bucket, if query param uploadId is
   * specified, this request is for abort multipart upload.
   * <p>
   * See: https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectDELETE.html
   * https://docs.aws.amazon.com/AmazonS3/latest/API/mpUploadAbort.html
   * for more details.
   */
  @DELETE
  public Response delete(
      @PathParam(BUCKET) String bucketName,
      @PathParam(PATH) String keyPath
  ) throws IOException, OS3Exception {
    ObjectRequestContext context = new ObjectRequestContext(S3GAction.DELETE_KEY, bucketName);
    try {
      return handler.handleDeleteRequest(context, keyPath);
    } catch (OMException ex) {
      throw newError(bucketName, keyPath, ex);
    }
  }

  @Override
  Response handleDeleteRequest(ObjectRequestContext context, String keyPath)
      throws IOException, OS3Exception {

    final long startNanos = context.getStartNanos();
    S3ConditionalRequest.DeleteCondition deleteCondition = null;

    try {
      deleteCondition = S3ConditionalRequest.parseDeleteCondition(getHeaders(), keyPath);

      getClientProtocol().deleteKey(context.getCachedVolumeName(), context.getBucketName(), keyPath, false,
          deleteCondition.getExpectedETag());

      getMetrics().updateDeleteKeySuccessStats(startNanos);
      return Response.status(Status.NO_CONTENT).build();
    } catch (OMException ex) {
      getMetrics().updateDeleteKeyFailureStats(startNanos);
      if (ex.getResult() == ResultCodes.KEY_NOT_FOUND) {
        if (deleteCondition != null && deleteCondition.hasIfMatch()) {
          throw newError(PRECOND_FAILED, keyPath, ex);
        }
        //NOT_FOUND is not a problem, AWS doesn't throw exception for missing
        // keys. Just return 204
        return Response.status(Status.NO_CONTENT).build();
      } else if (ex.getResult() == ResultCodes.ETAG_MISMATCH || ex.getResult() == ResultCodes.ETAG_NOT_AVAILABLE) {
        throw newError(PRECOND_FAILED, keyPath, ex);
      } else if (ex.getResult() == ResultCodes.DIRECTORY_NOT_EMPTY) {
        // With PREFIX metadata layout, a dir deletion without recursive flag
        // to true will throw DIRECTORY_NOT_EMPTY error for a non-empty dir.
        // NOT_FOUND is not a problem, AWS doesn't throw exception for missing
        // keys. Just return 204
        return Response.status(Status.NO_CONTENT).build();
      }
      throw newError(context.getBucketName(), keyPath, ex);
    } catch (Exception ex) {
      getMetrics().updateDeleteKeyFailureStats(startNanos);
      throw ex;
    }
  }

  /**
   * Initialize MultiPartUpload request.
   * <p>
   * Note: the specific content type is set by the HeaderPreprocessor.
   */
  @POST
  @Produces(MediaType.APPLICATION_XML)
  @Consumes(HeaderPreprocessor.MULTIPART_UPLOAD_MARKER)
  public Response initializeMultipartUpload(
      @PathParam(BUCKET) String bucket,
      @PathParam(PATH) String key
  ) throws IOException, OS3Exception {
    ObjectRequestContext context = new ObjectRequestContext(S3GAction.INIT_MULTIPART_UPLOAD, bucket);
    long startNanos = context.getStartNanos();

    try {
      OzoneBucket ozoneBucket = context.getBucket();
      S3Owner.verifyBucketOwnerCondition(getHeaders(), bucket, ozoneBucket.getOwner());
      final Map<String, String> sseHeaders = ServerSideEncryption.checkWrite(getHeaders(), ozoneBucket, key);

      Map<String, String> customMetadata =
          getCustomMetadataFromHeaders(getHeaders().getRequestHeaders());
      putContentType(customMetadata);
      putStandardObjectHeaders(customMetadata);
      ServerSideEncryption.putAlgorithm(customMetadata, sseHeaders);

      Map<String, String> tags = getTaggingFromHeaders(getHeaders());

      ReplicationConfig replicationConfig = getReplicationConfig(ozoneBucket);

      OmMultipartInfo multipartInfo =
          ozoneBucket.initiateMultipartUpload(key, replicationConfig, customMetadata, tags);

      MultipartUploadInitiateResponse multipartUploadInitiateResponse = new
          MultipartUploadInitiateResponse();

      multipartUploadInitiateResponse.setBucket(bucket);
      multipartUploadInitiateResponse.setKey(key);
      multipartUploadInitiateResponse.setUploadID(multipartInfo.getUploadID());

      auditWriteSuccess(context.getAction());
      getMetrics().updateInitMultipartUploadSuccessStats(startNanos);
      ResponseBuilder responseBuilder = Response.status(Status.OK).entity(multipartUploadInitiateResponse);
      addAbortHeadersIfAny(responseBuilder, multipartInfo.getLifecycleAbortInfo());
      return ServerSideEncryption.withHeaders(responseBuilder.build(), sseHeaders);
    } catch (OMException ex) {
      auditWriteFailure(context.getAction(), ex);
      getMetrics().updateInitMultipartUploadFailureStats(startNanos);
      if (ex.getResult() == ResultCodes.NOT_A_FILE) {
        // FSO rejects a multipart file whose key is an existing directory.
        // Match PutObject: this is a client path error, not an internal failure.
        OS3Exception os3Exception = newError(INVALID_REQUEST, key, ex);
        os3Exception.setErrorMessage("An error occurred (InvalidRequest) " +
            "when calling the PutObject/MPU PartUpload operation: " +
            OmConfig.Keys.ENABLE_FILESYSTEM_PATHS + " is enabled Keys are" +
            " considered as Unix Paths. Path has Violated FS Semantics " +
            "which caused put operation to fail.");
        throw os3Exception;
      }
      throw newError(bucket, key, ex);
    } catch (Exception ex) {
      auditWriteFailure(context.getAction(), ex);
      getMetrics().updateInitMultipartUploadFailureStats(startNanos);
      throw ex;
    }
  }

  /**
   * Complete a multipart upload.
   */
  @POST
  @Produces(MediaType.APPLICATION_XML)
  public Response completeMultipartUpload(
      @PathParam(BUCKET) String bucket,
      @PathParam(PATH) String key,
      CompleteMultipartUploadRequest multipartUploadRequest
  ) throws IOException, OS3Exception {
    ObjectRequestContext context = new ObjectRequestContext(S3GAction.COMPLETE_MULTIPART_UPLOAD, bucket);
    final String uploadID = queryParams().get(QueryParams.UPLOAD_ID, "");
    long startNanos = context.getStartNanos();
    List<CompleteMultipartUploadRequest.Part> partList =
        multipartUploadRequest.getPartList();
    // Using LinkedHashMap to preserve ordering of parts list.
    Map<Integer, String> partsMap = new LinkedHashMap<>();

    S3ConditionalRequest.WriteConditions writeConditions =
        S3ConditionalRequest.parseWriteConditions(getHeaders(), key);

    OmMultipartUploadCompleteInfo omMultipartUploadCompleteInfo;
    try {
      ServerSideEncryption.rejectCustomerKey(getHeaders(), key);
      // Reject an empty part list before contacting OM.
      if (partList == null || partList.isEmpty()) {
        throw newError(MALFORMED_XML, key);
      }

      OzoneBucket ozoneBucket = context.getBucket();
      S3Owner.verifyBucketOwnerCondition(getHeaders(), bucket, ozoneBucket.getOwner());

      for (CompleteMultipartUploadRequest.Part part : partList) {
        if (partsMap.put(part.getPartNumber(), stripQuotes(part.getETag())) != null) {
          throw newError(INVALID_PART_ORDER, key);
        }
      }
      if (LOG.isDebugEnabled()) {
        LOG.debug("Parts map {}", partsMap);
      }

      Long expectedDataGeneration = null;
      String expectedETag = null;
      if (writeConditions.isCreateIfAbsent()) {
        expectedDataGeneration = OzoneConsts.EXPECTED_GEN_CREATE_IF_ABSENT;
      } else if (writeConditions.hasIfMatch()) {
        expectedETag = writeConditions.getExpectedETag();
      }

      omMultipartUploadCompleteInfo = ozoneBucket.completeMultipartUpload(
          key, uploadID, partsMap, expectedDataGeneration, expectedETag, writeConditions.getExcludedETag());
      CompleteMultipartUploadResponse completeMultipartUploadResponse =
          new CompleteMultipartUploadResponse();
      completeMultipartUploadResponse.setBucket(bucket);
      completeMultipartUploadResponse.setKey(key);
      completeMultipartUploadResponse.setETag(
          wrapInQuotes(omMultipartUploadCompleteInfo.getHash()));
      // Location also setting as bucket name.
      completeMultipartUploadResponse.setLocation(bucket);
      auditWriteSuccess(context.getAction());
      getMetrics().updateCompleteMultipartUploadSuccessStats(startNanos);
      return Response.status(Status.OK).entity(completeMultipartUploadResponse)
          .build();
    } catch (OMException ex) {
      auditWriteFailure(context.getAction(), ex);
      getMetrics().updateCompleteMultipartUploadFailureStats(startNanos);
      if (ex.getResult() == ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR) {
        throw newError(NO_SUCH_UPLOAD, uploadID, ex);
      } else if (ex.getResult() == ResultCodes.NOT_A_FILE) {
        OS3Exception os3Exception = newError(INVALID_REQUEST, key, ex);
        os3Exception.setErrorMessage("An error occurred (InvalidRequest) " +
            "when calling the CompleteMultipartUpload operation: " +
            OmConfig.Keys.ENABLE_FILESYSTEM_PATHS + " is enabled Keys are " +
            "considered as Unix Paths. Path has Violated FS Semantics " +
            "which caused failure for MPU");
        throw os3Exception;
      } else if (ex.getResult() == ResultCodes.KEY_ALREADY_EXISTS
          || ex.getResult() == ResultCodes.ETAG_MISMATCH
          || ex.getResult() == ResultCodes.ETAG_NOT_AVAILABLE) {
        throw newError(PRECOND_FAILED, key, ex);
      }
      throw newError(bucket, key, ex);
    } catch (Exception ex) {
      auditWriteFailure(context.getAction(), ex);
      getMetrics().updateCompleteMultipartUploadFailureStats(startNanos);
      throw ex;
    }
  }

  @SuppressWarnings("checkstyle:MethodLength")
  private Response createMultipartKey(OzoneBucket ozoneBucket,
      String key, long length,
      final InputStream body, PerformanceStringBuilder perf)
      throws IOException, OS3Exception {
    long startNanos = Time.monotonicNowNanos();
    final String uploadID = queryParams().get(QueryParams.UPLOAD_ID);
    final int partNumber = queryParams().getInt(QueryParams.PART_NUMBER, 0);
    String copyHeader = null;
    MultiDigestInputStream multiDigestInputStream = null;
    final String bucketName = ozoneBucket.getName();
    try {
      String amzDecodedLength = getHeaders().getHeaderString(DECODED_CONTENT_LENGTH_HEADER);
      S3ChunkInputStreamInfo chunkInputStreamInfo = getS3ChunkInputStreamInfo(
          body, length, amzDecodedLength, key);
      multiDigestInputStream = chunkInputStreamInfo.getMultiDigestInputStream();
      length = chunkInputStreamInfo.getEffectiveLength();
      final boolean wantDerivedKey = chunkInputStreamInfo.isChunkSignatureVerificationRequired();

      copyHeader = getHeaders().getHeaderString(COPY_SOURCE_HEADER);
      ReplicationConfig replicationConfig = getReplicationConfig(ozoneBucket);

      boolean enableEC = false;
      if ((replicationConfig != null &&
          replicationConfig.getReplicationType()  == EC) ||
          ozoneBucket.getReplicationConfig() instanceof ECReplicationConfig) {
        enableEC = true;
      }

      if (isDatastreamEnabled() && !enableEC && copyHeader == null) {
        perf.appendStreamMode();
        return ObjectEndpointStreaming
            .createMultipartKey(ozoneBucket, key, length, partNumber,
                uploadID, getChunkSize(), multiDigestInputStream, perf, getHeaders(),
                wantDerivedKey,
                derivedKey -> attachChunkValidator(chunkInputStreamInfo, key, derivedKey));
      }
      // OmMultipartCommitUploadPartInfo can only be gotten after the
      // OzoneOutputStream is closed, so we need to get and save the commit info.
      final OmMultipartCommitUploadPartInfo omMultipartCommitUploadPartInfo;
      long metadataLatencyNs;
      if (copyHeader != null) {
        Pair<String, String> result = parseSourceHeader(copyHeader);
        String sourceBucket = result.getLeft();
        String sourceKey = result.getRight();
        if (S3Owner.hasBucketOwnershipVerificationConditions(getHeaders())) {
          final String sourceBucketOwner = runWithS3ActionString(
              "GetObject", () -> getClientProtocol().getBucketDetails(ozoneBucket.getVolumeName(), sourceBucket)
                  .getOwner());
          S3Owner.verifyBucketOwnerConditionOnCopyOperation(getHeaders(), sourceBucket, sourceBucketOwner, bucketName,
              ozoneBucket.getOwner());
        }

        final OzoneKeyDetails sourceKeyDetails = runWithS3ActionString(
            "GetObject", () -> getClientProtocol().getKeyDetails(ozoneBucket.getVolumeName(), sourceBucket, sourceKey));
        String range =
            getHeaders().getHeaderString(COPY_SOURCE_HEADER_RANGE);
        RangeHeader rangeHeader = null;
        if (range != null) {
          Matcher matcher = RANGE_HEADER_MATCH_PATTERN.matcher(range);
          if (!matcher.matches()
              || matcher.group("start").isEmpty()
              || matcher.group("end").isEmpty()) {
            throw newError(S3ErrorTable.INVALID_ARGUMENT, range);
          }
          long startOffset = Long.parseLong(matcher.group("start"));
          long endOffset = Long.parseLong(matcher.group("end"));
          long sourceSize = sourceKeyDetails.getDataSize();
          if (startOffset > endOffset || endOffset >= sourceSize) {
            throw newError(S3ErrorTable.INVALID_RANGE, range);
          }
          rangeHeader = new RangeHeader(startOffset, endOffset, false, false);
          // When copy Range, the size of the target key is the
          // length specified by COPY_SOURCE_HEADER_RANGE.
          length = endOffset - startOffset + 1;
        } else {
          length = sourceKeyDetails.getDataSize();
        }
        S3ConditionalRequest.evaluatePreconditions(getHeaders(), sourceBucket + "/" + sourceKey,
            sourceKeyDetails, S3ConditionalRequest.PreconditionContext.COPY_SOURCE);

        final MessageDigest md5Digest = getMD5DigestInstance();
        // Open the UploadPartCopy source stream under GetObject so source read retries use that action for
        // OM metadata refreshes.
        try (OzoneInputStream sourceObject = runWithS3ActionString("GetObject", sourceKeyDetails::getContent);
             DigestInputStream sourceDigestInputStream =
                 new DigestInputStream(sourceObject, md5Digest)) {
          final long[] copyLengthHolder = new long[1];
          final long[] metadataLatencyHolder = new long[1];
          if (range != null) {
            final long skipped =
                sourceDigestInputStream.skip(rangeHeader.getStartOffset());
            if (skipped != rangeHeader.getStartOffset()) {
              throw new EOFException(
                  "Bytes to skip: "
                      + rangeHeader.getStartOffset() + " actual: " + skipped);
            }
          }
          final long finalLength = length;
          omMultipartCommitUploadPartInfo = runWithS3ActionString("PutObject", () -> {
            final OzoneOutputStream ozoneOutputStream = getClientProtocol().createMultipartKey(
                ozoneBucket.getVolumeName(), bucketName, key, finalLength, partNumber, uploadID);
            try (S3ObjectWriteGuard writeGuard =
                new S3ObjectWriteGuard(ozoneOutputStream, finalLength, key)) {
              metadataLatencyHolder[0] = getMetrics().updateCopyKeyMetadataStats(startNanos);
              copyLengthHolder[0] = writeGuard.copyFrom(
                  sourceDigestInputStream, getIOBufferSize(finalLength));
              writeGuard.getMetadata().putAll(sourceKeyDetails.getMetadata());
              final String md5Hash = Hex.encodeHexString(md5Digest.digest());
              writeGuard.getMetadata().put(OzoneConsts.ETAG, md5Hash);
              writeGuard.addPreCommit(
                  () -> requirePartETag(writeGuard.getMetadata()));
              writeGuard.markTransferComplete();
            }
            return ozoneOutputStream.getCommitUploadPartInfo();
          });
          metadataLatencyNs = metadataLatencyHolder[0];
          getMetrics().incCopyObjectSuccessLength(copyLengthHolder[0]);
          perf.appendSizeBytes(copyLengthHolder[0]);
        }
      } else {
        final long putLength;
        // We don't need runWithS3ActionString("PutObject"...) here because the action in this else branch is
        // S3GAction.CREATE_MULTIPART_KEY and this has a mapping in S3GActionIamMapper to "PutObject", so it's covered.
        // In the if branch of the code, the request action is set to S3GAction.CREATE_MULTIPART_KEY_BY_COPY which is
        // mapped to null in S3GActionIamMapper (by design, since it needs "GetObject" on the source and "PutObject"
        // on the destination).
        final long expectedLength = length;
        final OzoneOutputStream ozoneOutputStream = getClientProtocol().createMultipartKey(
            ozoneBucket.getVolumeName(), bucketName, key, expectedLength, partNumber, uploadID, wantDerivedKey);
        try (S3ObjectWriteGuard writeGuard = new S3ObjectWriteGuard(ozoneOutputStream, expectedLength, key)) {
          metadataLatencyNs =
              getMetrics().updatePutKeyMetadataStats(startNanos);
          writeGuard.onKeyOpened(derivedKey -> attachChunkValidator(chunkInputStreamInfo, key, derivedKey));
          putLength = writeGuard.copyFrom(multiDigestInputStream, getIOBufferSize(expectedLength));
          final byte[] digest = multiDigestInputStream.getMessageDigest(OzoneConsts.MD5_HASH).digest();
          final String md5Hash = Hex.encodeHexString(digest);
          final String clientContentMD5 = getHeaders().getHeaderString(S3Consts.CHECKSUM_HEADER);
          if (clientContentMD5 != null) {
            final CheckedRunnable<IOException> checkContentMD5Hook = () -> {
              S3Utils.validateContentMD5(clientContentMD5, md5Hash, key);
            };
            writeGuard.addPreCommit(checkContentMD5Hook);
          }
          writeGuard.checkContentSha256(multiDigestInputStream,
              getHeaders().getHeaderString(S3Consts.X_AMZ_CONTENT_SHA256));
          writeGuard.getMetadata().put(OzoneConsts.ETAG, md5Hash);
          writeGuard.addPreCommit(
              () -> requirePartETag(writeGuard.getMetadata()));
          writeGuard.markTransferComplete();
        }
        omMultipartCommitUploadPartInfo = ozoneOutputStream.getCommitUploadPartInfo();
        getMetrics().incPutKeySuccessLength(putLength);
        perf.appendSizeBytes(putLength);
      }
      perf.appendMetaLatencyNanos(metadataLatencyNs);

      String eTag = omMultipartCommitUploadPartInfo.getETag();
      // If the OmMultipartCommitUploadPartInfo does not contain eTag,
      // fall back to MPU part name for compatibility in case the (old) OM
      // does not return the eTag field
      if (StringUtils.isEmpty(eTag)) {
        eTag = omMultipartCommitUploadPartInfo.getPartName();
      }
      eTag = wrapInQuotes(eTag);

      if (copyHeader != null) {
        getMetrics().updateCopyObjectSuccessStats(startNanos);
        final Instant lastModified = Instant.ofEpochMilli(omMultipartCommitUploadPartInfo.getModificationTime());
        return Response.ok(new CopyPartResult(eTag, lastModified)).build();
      } else {
        getMetrics().updateCreateMultipartKeySuccessStats(startNanos);
        return Response.ok().header(HttpHeaders.ETAG, eTag).build();
      }

    } catch (OMException ex) {
      if (copyHeader != null) {
        getMetrics().updateCopyObjectFailureStats(startNanos);
      } else {
        getMetrics().updateCreateMultipartKeyFailureStats(startNanos);
      }
      if (ex.getResult() == ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR) {
        throw newError(NO_SUCH_UPLOAD, uploadID, ex);
      } else if (ex.getResult() == ResultCodes.INVALID_PART) {
        OS3Exception os3Exception = newError(
            S3ErrorTable.INVALID_ARGUMENT, String.valueOf(partNumber), ex);
        os3Exception.setErrorMessage(ex.getMessage());
        throw os3Exception;
      }
      throw newError(bucketName, key, ex);
    } catch (IOException | RuntimeException ex) {
      // Ensure we handle permission failures - these can surface as IOException wrapping OMException.
      if (copyHeader != null) {
        getMetrics().updateCopyObjectFailureStats(startNanos);
      } else {
        getMetrics().updateCreateMultipartKeyFailureStats(startNanos);
      }
      final OMException omEx = (OMException) HddsClientUtils.containsException(ex, OMException.class);
      if (omEx != null) {
        if (omEx.getResult() == ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR) {
          throw newError(NO_SUCH_UPLOAD, uploadID, omEx);
        } else {
          throw newError(bucketName, key, omEx);
        }
      }
      throw ex;
    } finally {
      // Reset the thread-local message digest instance in case of exception
      // and MessageDigest#digest is never called
      if (multiDigestInputStream != null) {
        multiDigestInputStream.resetDigests();
      }
    }
  }

  /**
   * Writes the source object content to the destination key. When {@code reusedETag} is null the
   * MD5 digest {@code src} computes during the copy becomes the destination ETag; otherwise
   * {@code reusedETag} is stored as-is and {@code src} has digesting switched off, so the content
   * is not re-hashed.
   */
  @SuppressWarnings("checkstyle:ParameterNumber")
  CopyResult copy(DigestInputStream src, String reusedETag, long srcKeyLen,
      String destKey, OzoneBucket destBucket,
      ReplicationConfig replication,
      Map<String, String> metadata,
      PerformanceStringBuilder perf, long startNanos,
      Map<String, String> tags,
      S3ConditionalRequest.WriteConditions writeConditions)
      throws IOException {
    long copyLength;
    final String eTag;
    final long modificationTime;
    if (isDatastreamEnabled() && !(replication != null &&
        replication.getReplicationType() == EC) &&
        srcKeyLen > getDatastreamMinLength()) {
      perf.appendStreamMode();
      final CopyResult copyResult = ObjectEndpointStreaming
          .copyKeyWithStream(destBucket, destKey, srcKeyLen,
              getChunkSize(), replication, metadata, src, reusedETag, perf, startNanos, tags,
              writeConditions);
      eTag = copyResult.getETag();
      copyLength = copyResult.getSize();
      modificationTime = copyResult.getModificationTime();
    } else {
      final long expectedLength = srcKeyLen;
      final OzoneOutputStream destStream = openKeyForPut(
          destBucket.getVolumeName(), destBucket.getName(), destKey, expectedLength,
          replication, metadata, tags, writeConditions, false);
      try (S3ObjectWriteGuard dest = new S3ObjectWriteGuard(destStream, expectedLength, destKey)) {
        long metadataLatencyNs =
            getMetrics().updateCopyKeyMetadataStats(startNanos);
        perf.appendMetaLatencyNanos(metadataLatencyNs);
        copyLength = dest.copyFrom(src, getIOBufferSize(expectedLength));
        eTag = reusedETag != null ? reusedETag
            : Hex.encodeHexString(src.getMessageDigest().digest());
        dest.getMetadata().put(OzoneConsts.ETAG, eTag);
        dest.markTransferComplete();
      }
      modificationTime = destStream.getModificationTime();
    }
    getMetrics().incCopyObjectSuccessLength(copyLength);
    perf.appendSizeBytes(copyLength);
    return new CopyResult(eTag, copyLength, modificationTime);
  }

  private CopyObjectResponse copyObject(OzoneBucket destinationBucket, String destkey,
      ReplicationConfig replicationConfig, Map<String, String> sseHeaders,
      PerformanceStringBuilder perf)
      throws OS3Exception, IOException {
    String destBucket = destinationBucket.getName();
    String copyHeader = getHeaders().getHeaderString(COPY_SOURCE_HEADER);
    String storageType = getHeaders().getHeaderString(STORAGE_CLASS_HEADER);
    boolean storageTypeDefault = StringUtils.isEmpty(storageType);

    long startNanos = Time.monotonicNowNanos();
    Pair<String, String> result = parseSourceHeader(copyHeader);

    String sourceBucket = result.getLeft();
    String sourceKey = result.getRight();
    String keyForError = sourceKey;
    final MessageDigest md5Digest = getMD5DigestInstance();

    if (S3Owner.hasBucketOwnershipVerificationConditions(getHeaders())) {
      final String sourceBucketOwner = runWithS3ActionString(
          "GetObject", () -> getClientProtocol().getBucketDetails(destinationBucket.getVolumeName(), sourceBucket)
              .getOwner());
      // The destBucket owner has already been checked in the caller method
      S3Owner.verifyBucketOwnerConditionOnCopyOperation(getHeaders(), sourceBucket, sourceBucketOwner, null, null);
    }
    try {
      final String volumeName = destinationBucket.getVolumeName();
      final OzoneKeyDetails sourceKeyDetails = runWithS3ActionString(
          "GetObject", () -> getClientProtocol().getKeyDetails(volumeName, sourceBucket, sourceKey));
      // Metadata directive is read up front: a self-copy is legal when metadata
      // is being replaced (x-amz-metadata-directive: REPLACE).
      final String metadataCopyDirective = getHeaders().getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER);
      final boolean replacingMetadata = CopyDirective.REPLACE.name().equals(metadataCopyDirective);

      // Checking whether we trying to copying to it self.
      if (sourceBucket.equals(destBucket) && sourceKey.equals(destkey)
          && !replacingMetadata) {
        // Self-copy without a metadata replacement. AWS still allows it
        // when a storage class is provided (aws cli passes storage type), so
        // only the default-storage-type case is rejected.
        if (storageTypeDefault) {
          OS3Exception ex = newError(S3ErrorTable.INVALID_REQUEST, copyHeader);
          ex.setErrorMessage("This copy request is illegal because it is " +
              "trying to copy an object to it self itself without changing " +
              "the object's metadata, storage class, website redirect " +
              "location or encryption attributes.");
          throw ex;
        } else {
          // TODO: Actually here we should change storage type, as ozone
          // still does not support this just returning dummy response
          // for now
          CopyObjectResponse copyObjectResponse = new CopyObjectResponse();
          copyObjectResponse.setETag(wrapInQuotes(sourceKeyDetails.getMetadata().get(OzoneConsts.ETAG)));
          copyObjectResponse.setLastModified(Instant.ofEpochMilli(
              Time.now()));
          return copyObjectResponse;
        }
      }

      String sourceKeyPath = sourceBucket + "/" + sourceKey;
      S3ConditionalRequest.evaluatePreconditions(getHeaders(), sourceKeyPath,
          sourceKeyDetails, S3ConditionalRequest.PreconditionContext.COPY_SOURCE);

      S3ConditionalRequest.WriteConditions writeConditions =
          S3ConditionalRequest.parseWriteConditions(getHeaders(), destkey);

      long sourceKeyLen = sourceKeyDetails.getDataSize();

      // Object tagging in copyObject with tagging directive
      Map<String, String> tags;
      String tagCopyDirective = getHeaders().getHeaderString(TAG_DIRECTIVE_HEADER);
      if (StringUtils.isEmpty(tagCopyDirective) || tagCopyDirective.equals(CopyDirective.COPY.name())) {
        // Tag-set will be copied from the source directly
        tags = sourceKeyDetails.getTags();
      } else if (tagCopyDirective.equals(CopyDirective.REPLACE.name())) {
        // Replace the tags with the tags from the request headers
        tags = getTaggingFromHeaders(getHeaders());
      } else {
        OS3Exception ex = newError(INVALID_ARGUMENT, tagCopyDirective);
        ex.setErrorMessage("An error occurred (InvalidArgument) " +
            "when calling the CopyObject operation: " +
            "The tagging copy directive specified is invalid. Valid values are COPY or REPLACE.");
        throw ex;
      }

      // Custom metadata in copyObject with metadata directive
      Map<String, String> customMetadata;
      if (StringUtils.isEmpty(metadataCopyDirective) || metadataCopyDirective.equals(CopyDirective.COPY.name())) {
        // The custom metadata will be copied from the source key
        customMetadata = new HashMap<>(sourceKeyDetails.getMetadata());
        customMetadata.remove(OmKeyInfo.COMPLETED_UPLOAD_ID);
        customMetadata.remove(OmKeyInfo.COMPLETED_UPLOAD_PARTS);
      } else if (metadataCopyDirective.equals(CopyDirective.REPLACE.name())) {
        // Replace the metadata with the metadata form the request headers
        customMetadata = getCustomMetadataFromHeaders(getHeaders().getRequestHeaders());
        // REPLACE: Content-Type and standard object headers come from the request.
        putContentType(customMetadata);
        putStandardObjectHeaders(customMetadata);
      } else {
        OS3Exception ex = newError(INVALID_ARGUMENT, metadataCopyDirective);
        ex.setErrorMessage("An error occurred (InvalidArgument) " +
            "when calling the CopyObject operation: " +
            "The metadata copy directive specified is invalid. Valid values are COPY or REPLACE.");
        throw ex;
      }
      ServerSideEncryption.putAlgorithm(customMetadata, sseHeaders);

      // A whole-object copy writes byte-identical content, so a plain (non-multipart) MD5 ETag
      // stored on the source is also the correct content MD5 for the destination and the data does
      // not need to be re-hashed during the copy. An aggregate "-N" ETag of an MPU-created source
      // is not a content MD5, so a fresh digest is still computed for it.
      final String sourceETag = sourceKeyDetails.getMetadata().get(OzoneConsts.ETAG);
      final String reusedETag = StringUtils.isNotEmpty(sourceETag) && !sourceETag.contains("-")
          ? stripQuotes(sourceETag) : null;

      try (OzoneInputStream src = runWithS3ActionString(
              "GetObject", sourceKeyDetails::getContent);
           DigestInputStream sourceDigestInputStream = new DigestInputStream(src, md5Digest)) {
        getMetrics().updateCopyKeyMetadataStats(startNanos);
        if (reusedETag != null) {
          // Nothing reads the digest in this case, so do not hash the copied bytes at all.
          sourceDigestInputStream.on(false);
        }
        keyForError = destkey;
        final CopyResult copyResult = runWithS3ActionString("PutObject", () ->
            copy(sourceDigestInputStream, reusedETag, sourceKeyLen, destkey, destinationBucket,
              replicationConfig, customMetadata, perf, startNanos, tags, writeConditions));

        getMetrics().updateCopyObjectSuccessStats(startNanos);
        CopyObjectResponse copyObjectResponse = new CopyObjectResponse();
        copyObjectResponse.setETag(wrapInQuotes(copyResult.getETag()));
        copyObjectResponse.setLastModified(Instant.ofEpochMilli(copyResult.getModificationTime()));
        return copyObjectResponse;
      }
    } catch (OMException ex) {
      if (ex.getResult() == ResultCodes.KEY_NOT_FOUND) {
        throw newError(S3ErrorTable.NO_SUCH_KEY, keyForError, ex);
      } else if (ex.getResult() == ResultCodes.BUCKET_NOT_FOUND) {
        throw newError(S3ErrorTable.NO_SUCH_BUCKET, sourceBucket, ex);
      } else if (ex.getResult() == ResultCodes.ATOMIC_WRITE_CONFLICT
          || ex.getResult() == ResultCodes.KEY_ALREADY_EXISTS
          || ex.getResult() == ResultCodes.ETAG_MISMATCH
          || ex.getResult() == ResultCodes.ETAG_NOT_AVAILABLE) {
        throw newError(PRECOND_FAILED, destkey, ex);
      }
      throw newError(destBucket + "/" + destkey, ex);
    } finally {
      // Reset the thread-local message digest instance in case of exception
      // and MessageDigest#digest is never called
      md5Digest.reset();
    }
  }

  /**
   * Opens a key for put, applying conditional write logic based on
   * If-None-Match and If-Match headers. Only signed multi-chunk uploads ask OM to piggyback
   * the derived signing key (HDDS-15140); every other PUT passes false.
   */
  @SuppressWarnings("checkstyle:ParameterNumber")
  private OzoneOutputStream openKeyForPut(String volumeName, String bucketName, String keyPath, long length,
      ReplicationConfig replicationConfig, Map<String, String> customMetadata,
      Map<String, String> tags,
      S3ConditionalRequest.WriteConditions writeConditions, boolean derivedKeyPiggyBacking)
      throws IOException {
    if (writeConditions.isCreateIfAbsent()) {
      return getClientProtocol().createKeyIfNotExists(
          volumeName, bucketName, keyPath, length, replicationConfig,
          customMetadata, tags, derivedKeyPiggyBacking);
    } else if (writeConditions.hasIfNoneMatch()) {
      return getClientProtocol().createKeyIfNoneMatch(volumeName, bucketName, keyPath, length,
          writeConditions.getExcludedETag(), replicationConfig, customMetadata, tags, derivedKeyPiggyBacking);
    } else if (writeConditions.hasIfMatch()) {
      return getClientProtocol().rewriteKeyIfMatch(
          volumeName, bucketName, keyPath, length,
          writeConditions.getExpectedETag(),
          replicationConfig, customMetadata, tags, derivedKeyPiggyBacking);
    } else {
      return getClientProtocol().createKey(
          volumeName, bucketName, keyPath, length, replicationConfig,
          customMetadata, tags, derivedKeyPiggyBacking);
    }
  }

  /** Request context shared among {@code ObjectOperationHandler}s. */
  final class ObjectRequestContext extends S3RequestContext {
    private final String bucketName;

    /** @param action best guess on action based on request method, may be refined later by handlers */
    ObjectRequestContext(S3GAction action, String bucketName) {
      super(ObjectEndpoint.this, action);
      this.bucketName = bucketName;
    }

    String getBucketName() {
      return bucketName;
    }

    OzoneBucket getBucket() throws IOException {
      return getBucket(bucketName);
    }

  }
}
