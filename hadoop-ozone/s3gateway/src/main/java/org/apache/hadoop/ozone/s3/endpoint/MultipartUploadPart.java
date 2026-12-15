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

import static org.apache.hadoop.ozone.s3.endpoint.EndpointBase.getMD5DigestInstance;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointBase.parseSourceHeader;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_UPLOAD;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.COPY_SOURCE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.COPY_SOURCE_HEADER_RANGE;
import static org.apache.hadoop.ozone.s3.util.S3Consts.DECODED_CONTENT_LENGTH_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.RANGE_HEADER_MATCH_PATTERN;
import static org.apache.hadoop.ozone.s3.util.S3Utils.wrapInQuotes;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Map;
import java.util.regex.Matcher;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.scm.client.HddsClientUtils;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.AuditLogger.PerformanceStringBuilder;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneKeyDetails;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.OmMultipartCommitUploadPartInfo;
import org.apache.hadoop.ozone.s3.MultiDigestInputStream;
import org.apache.hadoop.ozone.s3.endpoint.EndpointBase.S3ChunkInputStreamInfo;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.RangeHeader;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.hadoop.ozone.s3.util.S3Utils;
import org.apache.hadoop.util.Time;
import org.apache.ratis.util.function.CheckedRunnable;

/**
 * Handles multipart UploadPart and UploadPartCopy PUT operations.
 */
final class MultipartUploadPart {

  private final ObjectEndpoint endpoint;
  private final OzoneBucket ozoneBucket;
  private final String bucketName;
  private final String key;
  private final String uploadID;
  private final PerformanceStringBuilder perf;
  private final long startNanos;

  private MultipartUploadPart(ObjectEndpoint endpoint, OzoneBucket ozoneBucket,
      String key, String uploadID, PerformanceStringBuilder perf) {
    this.endpoint = endpoint;
    this.ozoneBucket = ozoneBucket;
    this.bucketName = ozoneBucket.getName();
    this.key = key;
    this.uploadID = uploadID;
    this.perf = perf;
    this.startNanos = Time.monotonicNowNanos();
  }

  static Response upload(ObjectEndpoint endpoint, OzoneBucket ozoneBucket,
      String key, long length, InputStream body, PerformanceStringBuilder perf)
      throws IOException, OS3Exception {
    final String uploadID = endpoint.queryParams().get(QueryParams.UPLOAD_ID);
    return new MultipartUploadPart(endpoint, ozoneBucket, key, uploadID, perf)
        .execute(length, body);
  }

  private Response execute(long length, InputStream body) throws IOException, OS3Exception {
    final int partNumber = endpoint.queryParams().getInt(QueryParams.PART_NUMBER, 0);
    String copyHeader = null;
    MultiDigestInputStream multiDigestInputStream = null;
    try {
      String amzDecodedLength = endpoint.getHeaders().getHeaderString(DECODED_CONTENT_LENGTH_HEADER);
      S3ChunkInputStreamInfo chunkInputStreamInfo = endpoint.getS3ChunkInputStreamInfo(
          body, length, amzDecodedLength, key);
      multiDigestInputStream = chunkInputStreamInfo.getMultiDigestInputStream();

      copyHeader = endpoint.getHeaders().getHeaderString(COPY_SOURCE_HEADER);
      ReplicationConfig replicationConfig = endpoint.getReplicationConfig(ozoneBucket);
      boolean enableEC = ObjectEndpoint.isECEnabled(ozoneBucket, replicationConfig);

      if (copyHeader != null) {
        return uploadPartCopy(partNumber, copyHeader);
      }
      return uploadPart(partNumber, chunkInputStreamInfo, enableEC);
    } catch (OMException ex) {
      recordFailureMetrics(copyHeader);
      throw translateOMException(ex, partNumber);
    } catch (IOException | RuntimeException ex) {
      // Ensure we handle permission failures - these can surface as IOException wrapping OMException.
      recordFailureMetrics(copyHeader);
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

  private Response uploadPart(int partNumber, S3ChunkInputStreamInfo chunkInputStreamInfo,
      boolean enableEC) throws IOException {
    final MultiDigestInputStream multiDigestInputStream = chunkInputStreamInfo.getMultiDigestInputStream();
    final long expectedLength = chunkInputStreamInfo.getEffectiveLength();
    final boolean wantDerivedKey = chunkInputStreamInfo.isChunkSignatureVerificationRequired();

    if (endpoint.isDatastreamEnabled() && !enableEC) {
      perf.appendStreamMode();
      return ObjectEndpointStreaming.createMultipartKey(ozoneBucket, key, expectedLength, partNumber,
          uploadID, endpoint.getChunkSize(), multiDigestInputStream, perf, endpoint.getHeaders(),
          wantDerivedKey, derivedKey -> endpoint.attachChunkValidator(chunkInputStreamInfo, key, derivedKey));
    }

    // We don't need runWithS3ActionString("PutObject"...) here because the action in this branch is
    // S3GAction.CREATE_MULTIPART_KEY and this has a mapping in S3GActionIamMapper to "PutObject", so it's covered.
    final long putLength;
    final long metadataLatencyNs;
    final OzoneOutputStream ozoneOutputStream = endpoint.getClientProtocol().createMultipartKey(
        ozoneBucket.getVolumeName(), bucketName, key, expectedLength, partNumber, uploadID, wantDerivedKey);
    try (S3ObjectWriteGuard writeGuard = new S3ObjectWriteGuard(ozoneOutputStream, expectedLength, key)) {
      metadataLatencyNs = endpoint.getMetrics().updatePutKeyMetadataStats(startNanos);
      writeGuard.onKeyOpened(derivedKey -> endpoint.attachChunkValidator(chunkInputStreamInfo, key, derivedKey));
      putLength = writeGuard.copyFrom(multiDigestInputStream, endpoint.getIOBufferSize(expectedLength));
      final byte[] digest = multiDigestInputStream.getMessageDigest(OzoneConsts.MD5_HASH).digest();
      final String md5Hash = Hex.encodeHexString(digest);
      final String clientContentMD5 = endpoint.getHeaders().getHeaderString(S3Consts.CHECKSUM_HEADER);
      if (clientContentMD5 != null) {
        final CheckedRunnable<IOException> checkContentMD5Hook = () -> {
          S3Utils.validateContentMD5(clientContentMD5, md5Hash, key);
        };
        writeGuard.addPreCommit(checkContentMD5Hook);
      }
      writeGuard.checkContentSha256(multiDigestInputStream,
          endpoint.getHeaders().getHeaderString(S3Consts.X_AMZ_CONTENT_SHA256));
      writeGuard.getMetadata().put(OzoneConsts.ETAG, md5Hash);
      writeGuard.addPreCommit(() -> requirePartETag(writeGuard.getMetadata()));
      writeGuard.markTransferComplete();
    }
    // OmMultipartCommitUploadPartInfo is only populated after OzoneOutputStream is closed.
    final OmMultipartCommitUploadPartInfo commitInfo = ozoneOutputStream.getCommitUploadPartInfo();
    endpoint.getMetrics().incPutKeySuccessLength(putLength);
    perf.appendSizeBytes(putLength);
    perf.appendMetaLatencyNanos(metadataLatencyNs);
    endpoint.getMetrics().updateCreateMultipartKeySuccessStats(startNanos);
    return Response.ok().header(HttpHeaders.ETAG, resolvePartETag(commitInfo)).build();
  }

  private Response uploadPartCopy(int partNumber, String copyHeader) throws IOException {
    Pair<String, String> result = parseSourceHeader(copyHeader);
    String sourceBucket = result.getLeft();
    String sourceKey = result.getRight();
    if (S3Owner.hasBucketOwnershipVerificationConditions(endpoint.getHeaders())) {
      final String sourceBucketOwner = endpoint.runWithS3ActionString(
          "GetObject", () -> endpoint.getClientProtocol().getBucketDetails(ozoneBucket.getVolumeName(), sourceBucket)
              .getOwner());
      S3Owner.verifyBucketOwnerConditionOnCopyOperation(endpoint.getHeaders(), sourceBucket, sourceBucketOwner,
          bucketName, ozoneBucket.getOwner());
    }

    final OzoneKeyDetails sourceKeyDetails = endpoint.runWithS3ActionString(
        "GetObject", () -> endpoint.getClientProtocol().getKeyDetails(
            ozoneBucket.getVolumeName(), sourceBucket, sourceKey));
    final String range = endpoint.getHeaders().getHeaderString(COPY_SOURCE_HEADER_RANGE);
    final RangeHeader rangeHeader = parseCopyRange(range, sourceKeyDetails.getDataSize());
    final long length = rangeHeader != null
        ? rangeHeader.getEndOffset() - rangeHeader.getStartOffset() + 1
        : sourceKeyDetails.getDataSize();

    S3ConditionalRequest.evaluatePreconditions(endpoint.getHeaders(), sourceBucket + "/" + sourceKey,
        sourceKeyDetails, S3ConditionalRequest.PreconditionContext.COPY_SOURCE);

    final MessageDigest md5Digest = getMD5DigestInstance();
    final CopiedPartResult copied;
    try (OzoneInputStream sourceObject = sourceKeyDetails.getContent();
         DigestInputStream sourceDigestInputStream = new DigestInputStream(sourceObject, md5Digest)) {
      if (rangeHeader != null) {
        final long skipped = sourceDigestInputStream.skip(rangeHeader.getStartOffset());
        if (skipped != rangeHeader.getStartOffset()) {
          throw new EOFException("Bytes to skip: " + rangeHeader.getStartOffset() + " actual: " + skipped);
        }
      }
      // S3GAction.CREATE_MULTIPART_KEY_BY_COPY maps to null in S3GActionIamMapper because copy requires
      // GetObject on the source and PutObject on the destination.
      copied = endpoint.runWithS3ActionString("PutObject",
          () -> writeCopiedPart(partNumber, length, sourceKeyDetails, sourceDigestInputStream));
    }

    endpoint.getMetrics().incCopyObjectSuccessLength(copied.copyLength);
    perf.appendSizeBytes(copied.copyLength);
    perf.appendMetaLatencyNanos(copied.metadataLatencyNs);
    endpoint.getMetrics().updateCopyObjectSuccessStats(startNanos);

    final String eTag = resolvePartETag(copied.commitInfo);
    final Instant lastModified = Instant.ofEpochMilli(copied.commitInfo.getModificationTime());
    return Response.ok(new CopyPartResult(eTag, lastModified)).build();
  }

  private CopiedPartResult writeCopiedPart(int partNumber, long length,
      OzoneKeyDetails sourceKeyDetails, DigestInputStream sourceDigestInputStream) throws IOException {
    final OzoneOutputStream ozoneOutputStream = endpoint.getClientProtocol().createMultipartKey(
        ozoneBucket.getVolumeName(), bucketName, key, length, partNumber, uploadID);
    final long metadataLatencyNs;
    final long copyLength;
    try (S3ObjectWriteGuard writeGuard = new S3ObjectWriteGuard(ozoneOutputStream, length, key)) {
      metadataLatencyNs = endpoint.getMetrics().updateCopyKeyMetadataStats(startNanos);
      copyLength = writeGuard.copyFrom(sourceDigestInputStream, endpoint.getIOBufferSize(length));
      writeGuard.getMetadata().putAll(sourceKeyDetails.getMetadata());
      final String md5Hash = Hex.encodeHexString(sourceDigestInputStream.getMessageDigest().digest());
      writeGuard.getMetadata().put(OzoneConsts.ETAG, md5Hash);
      writeGuard.addPreCommit(() -> requirePartETag(writeGuard.getMetadata()));
      writeGuard.markTransferComplete();
    }
    return new CopiedPartResult(ozoneOutputStream.getCommitUploadPartInfo(), copyLength, metadataLatencyNs);
  }

  private static RangeHeader parseCopyRange(String range, long sourceSize) throws OS3Exception {
    if (range == null) {
      return null;
    }
    Matcher matcher = RANGE_HEADER_MATCH_PATTERN.matcher(range);
    if (!matcher.matches()
        || matcher.group("start").isEmpty()
        || matcher.group("end").isEmpty()) {
      throw newError(S3ErrorTable.INVALID_ARGUMENT, range);
    }
    long startOffset = Long.parseLong(matcher.group("start"));
    long endOffset = Long.parseLong(matcher.group("end"));
    if (startOffset > endOffset || endOffset >= sourceSize) {
      throw newError(S3ErrorTable.INVALID_RANGE, range);
    }
    return new RangeHeader(startOffset, endOffset, false, false);
  }

  private static String resolvePartETag(OmMultipartCommitUploadPartInfo commitInfo) {
    String eTag = commitInfo.getETag();
    // Fall back to the MPU part name when talking to an older OM that does not return the ETag field.
    if (StringUtils.isEmpty(eTag)) {
      eTag = commitInfo.getPartName();
    }
    return wrapInQuotes(eTag);
  }

  private void recordFailureMetrics(String copyHeader) {
    if (copyHeader != null) {
      endpoint.getMetrics().updateCopyObjectFailureStats(startNanos);
    } else {
      endpoint.getMetrics().updateCreateMultipartKeyFailureStats(startNanos);
    }
  }

  private OS3Exception translateOMException(OMException ex, int partNumber) {
    if (ex.getResult() == ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR) {
      return newError(NO_SUCH_UPLOAD, uploadID, ex);
    } else if (ex.getResult() == ResultCodes.INVALID_PART) {
      OS3Exception os3Exception = newError(S3ErrorTable.INVALID_ARGUMENT, String.valueOf(partNumber), ex);
      os3Exception.setErrorMessage(ex.getMessage());
      return os3Exception;
    }
    return newError(bucketName, key, ex);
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
  static void requirePartETag(Map<String, String> metadata) throws IOException {
    if (metadata == null || StringUtils.isBlank(metadata.get(OzoneConsts.ETAG))) {
      throw new IOException("S3 multipart upload part cannot be committed without an ETag");
    }
  }

  private static final class CopiedPartResult {
    private final OmMultipartCommitUploadPartInfo commitInfo;
    private final long copyLength;
    private final long metadataLatencyNs;

    private CopiedPartResult(OmMultipartCommitUploadPartInfo commitInfo,
        long copyLength, long metadataLatencyNs) {
      this.commitInfo = commitInfo;
      this.copyLength = copyLength;
      this.metadataLatencyNs = metadataLatencyNs;
    }
  }
}
