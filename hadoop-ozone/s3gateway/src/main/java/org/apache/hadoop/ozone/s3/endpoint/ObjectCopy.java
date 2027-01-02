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
import static org.apache.hadoop.ozone.s3.endpoint.EndpointBase.getMD5DigestInstance;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointBase.parseSourceHeader;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.CONDITIONAL_REQUEST_CONFLICT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PRECOND_FAILED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CUSTOM_METADATA_COPY_DIRECTIVE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CopyDirective;
import static org.apache.hadoop.ozone.s3.util.S3Consts.IF_MATCH_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.IF_NONE_MATCH_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STORAGE_CLASS_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.TAG_DIRECTIVE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Utils.stripQuotes;
import static org.apache.hadoop.ozone.s3.util.S3Utils.wrapInQuotes;

import java.io.IOException;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.AuditLogger.PerformanceStringBuilder;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneKeyDetails;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles whole-object S3 CopyObject PUT operations.
 */
final class ObjectCopy {

  private static final Logger LOG = LoggerFactory.getLogger(ObjectCopy.class);
  private static final int MAX_SELF_COPY_ATTEMPTS = 3;

  private final ObjectEndpoint endpoint;
  private final OzoneBucket destinationBucket;
  private final String destBucket;
  private final String destKey;
  private final PerformanceStringBuilder perf;
  private final long startNanos;

  private ObjectCopy(ObjectEndpoint endpoint, OzoneBucket destinationBucket,
      String destKey, PerformanceStringBuilder perf) {
    this.endpoint = endpoint;
    this.destinationBucket = destinationBucket;
    this.destBucket = destinationBucket.getName();
    this.destKey = destKey;
    this.perf = perf;
    this.startNanos = Time.monotonicNowNanos();
  }

  static Response copyObject(ObjectEndpoint endpoint, OzoneBucket destinationBucket,
      String destKey, String copyHeader, ReplicationConfig replicationConfig, Map<String, String> sseHeaders,
      PerformanceStringBuilder perf) throws OS3Exception, IOException {
    CopyObjectResponse response = new ObjectCopy(endpoint, destinationBucket, destKey, perf)
        .execute(copyHeader, replicationConfig, sseHeaders);
    return Response.status(Status.OK).entity(response).header("Connection", "close").build();
  }

  private CopyObjectResponse execute(String copyHeader, ReplicationConfig replicationConfig,
      Map<String, String> sseHeaders) throws OS3Exception, IOException {
    final boolean conditional = endpoint.getHeaders().getHeaderString(IF_MATCH_HEADER) != null
        || endpoint.getHeaders().getHeaderString(IF_NONE_MATCH_HEADER) != null;
    for (int attempt = 1;; attempt++) {
      try {
        return executeOnce(copyHeader, replicationConfig, sseHeaders);
      } catch (OS3Exception ex) {
        if (conditional || attempt == MAX_SELF_COPY_ATTEMPTS
            || !CONDITIONAL_REQUEST_CONFLICT.getCode().equals(ex.getCode())) {
          throw ex;
        }
        // Without a destination condition, fetch the new version and re-evaluate any source conditions.
        LOG.debug("Retrying self-copy of {}/{} after a conflict on attempt {}", destBucket, destKey, attempt);
      }
    }
  }

  private CopyObjectResponse executeOnce(String copyHeader, ReplicationConfig replicationConfig,
      Map<String, String> sseHeaders) throws OS3Exception, IOException {
    final CopySource copySource = parseSourceHeader(copyHeader);
    final String sourceBucket = copySource.bucket();
    final String sourceKey = copySource.key();
    String keyForError = sourceKey;
    final boolean selfCopy = sourceBucket.equals(destBucket) && sourceKey.equals(destKey);
    final MessageDigest md5Digest = getMD5DigestInstance();

    if (S3Owner.hasBucketOwnershipVerificationConditions(endpoint.getHeaders())) {
      final String sourceBucketOwner = endpoint.runWithS3ActionString(
          "GetObject", () -> endpoint.getClientProtocol()
              .getBucketDetails(destinationBucket.getVolumeName(), sourceBucket).getOwner());
      // The destBucket owner has already been checked in the auditing handler.
      S3Owner.verifyBucketOwnerConditionOnCopyOperation(
          endpoint.getHeaders(), sourceBucket, sourceBucketOwner, null, null);
    }

    try {
      final String volumeName = destinationBucket.getVolumeName();
      final OzoneKeyDetails sourceKeyDetails = endpoint.runWithS3ActionString(
          "GetObject", () -> endpoint.getClientProtocol().getKeyDetails(volumeName, sourceBucket, sourceKey));
      // A self-copy is legal only when it replaces the metadata or specifies a storage class.
      final String metadataCopyDirective =
          endpoint.getHeaders().getHeaderString(CUSTOM_METADATA_COPY_DIRECTIVE_HEADER);
      final boolean replacingMetadata = CopyDirective.REPLACE.name().equals(metadataCopyDirective);

      if (selfCopy && !replacingMetadata
          && StringUtils.isEmpty(endpoint.getHeaders().getHeaderString(STORAGE_CLASS_HEADER))) {
        OS3Exception ex = newError(S3ErrorTable.INVALID_REQUEST, copyHeader);
        ex.setErrorMessage("This copy request is illegal because it is trying to copy an object to itself without " +
            "changing the object's metadata, storage class, website redirect location or encryption attributes.");
        throw ex;
      }
      if (selfCopy && !sourceKeyDetails.isFile()) {
        // FSO checks the file generation before checking for a directory, which would look like a conflict.
        OS3Exception ex = newError(S3ErrorTable.INVALID_REQUEST, destKey);
        ex.setErrorMessage("Cannot copy a directory onto itself.");
        throw ex;
      }

      String sourceKeyPath = sourceBucket + "/" + sourceKey;
      S3ConditionalRequest.evaluatePreconditions(endpoint.getHeaders(), sourceKeyPath,
          sourceKeyDetails, S3ConditionalRequest.PreconditionContext.COPY_SOURCE);

      final S3ConditionalRequest.WriteConditions requestConditions =
          S3ConditionalRequest.parseWriteConditions(endpoint.getHeaders(), destKey);
      // A self-copy must not overwrite a change made to the object after it was read above.
      final S3ConditionalRequest.WriteConditions writeConditions =
          selfCopy ? requestConditions.forRewriteOf(sourceKeyDetails) : requestConditions;

      long sourceKeyLen = sourceKeyDetails.getDataSize();
      Map<String, String> tags = resolveTags(sourceKeyDetails);
      Map<String, String> customMetadata = resolveMetadata(sourceKeyDetails, metadataCopyDirective, sseHeaders);

      // A whole-object copy writes byte-identical content, so a plain (non-multipart) MD5 ETag
      // stored on the source is also the correct content MD5 for the destination and the data does
      // not need to be re-hashed during the copy. An aggregate "-N" ETag of an MPU-created source
      // is not a content MD5, so a fresh digest is still computed for it.
      final String sourceETag = sourceKeyDetails.getMetadata().get(OzoneConsts.ETAG);
      final String reusedETag = StringUtils.isNotEmpty(sourceETag) && !sourceETag.contains("-")
          ? stripQuotes(sourceETag) : null;

      try (OzoneInputStream src = endpoint.runWithS3ActionString("GetObject", sourceKeyDetails::getContent);
           DigestInputStream sourceDigestInputStream = new DigestInputStream(src, md5Digest)) {
        endpoint.getMetrics().updateCopyKeyMetadataStats(startNanos);
        if (reusedETag != null) {
          // Nothing reads the digest in this case, so do not hash the copied bytes at all.
          sourceDigestInputStream.on(false);
        }
        keyForError = destKey;
        final CopyResult copyResult;
        try {
          copyResult = endpoint.runWithS3ActionString("PutObject", () ->
              copyKey(sourceDigestInputStream, reusedETag, sourceKeyLen,
                  replicationConfig, customMetadata, tags, writeConditions));
        } catch (OMException ex) {
          // OM reports a changed generation as KEY_NOT_FOUND at key open and as ATOMIC_WRITE_CONFLICT at commit.
          if (selfCopy && (ex.getResult() == ResultCodes.KEY_NOT_FOUND
              || ex.getResult() == ResultCodes.ATOMIC_WRITE_CONFLICT)) {
            throw newError(CONDITIONAL_REQUEST_CONFLICT, destKey, ex);
          }
          throw ex;
        }

        endpoint.getMetrics().updateCopyObjectSuccessStats(startNanos);
        CopyObjectResponse copyObjectResponse = new CopyObjectResponse();
        copyObjectResponse.setETag(wrapInQuotes(copyResult.getETag()));
        copyObjectResponse.setLastModified(Instant.ofEpochMilli(copyResult.getModificationTime()));
        return copyObjectResponse;
      }
    } catch (OMException ex) {
      throw translateOMException(ex, sourceBucket, keyForError);
    } finally {
      // Reset the thread-local message digest instance in case of exception
      // and MessageDigest#digest is never called.
      md5Digest.reset();
    }
  }

  private Map<String, String> resolveTags(OzoneKeyDetails sourceKeyDetails) {
    String tagCopyDirective = endpoint.getHeaders().getHeaderString(TAG_DIRECTIVE_HEADER);
    if (StringUtils.isEmpty(tagCopyDirective) || tagCopyDirective.equals(CopyDirective.COPY.name())) {
      return sourceKeyDetails.getTags();
    } else if (tagCopyDirective.equals(CopyDirective.REPLACE.name())) {
      return endpoint.getTaggingFromHeaders(endpoint.getHeaders());
    }
    OS3Exception ex = newError(INVALID_ARGUMENT, tagCopyDirective);
    ex.setErrorMessage("An error occurred (InvalidArgument) " +
        "when calling the CopyObject operation: " +
        "The tagging copy directive specified is invalid. Valid values are COPY or REPLACE.");
    throw ex;
  }

  private Map<String, String> resolveMetadata(OzoneKeyDetails sourceKeyDetails,
      String metadataCopyDirective, Map<String, String> sseHeaders) {
    Map<String, String> customMetadata;
    if (StringUtils.isEmpty(metadataCopyDirective) || metadataCopyDirective.equals(CopyDirective.COPY.name())) {
      customMetadata = new HashMap<>(sourceKeyDetails.getMetadata());
      customMetadata.remove(OmKeyInfo.COMPLETED_UPLOAD_ID);
      customMetadata.remove(OmKeyInfo.COMPLETED_UPLOAD_PARTS);
    } else if (metadataCopyDirective.equals(CopyDirective.REPLACE.name())) {
      customMetadata = endpoint.getObjectMetadataFromRequest();
    } else {
      OS3Exception ex = newError(INVALID_ARGUMENT, metadataCopyDirective);
      ex.setErrorMessage("An error occurred (InvalidArgument) " +
          "when calling the CopyObject operation: " +
          "The metadata copy directive specified is invalid. Valid values are COPY or REPLACE.");
      throw ex;
    }
    ServerSideEncryption.putAlgorithm(customMetadata, sseHeaders);
    return customMetadata;
  }

  /**
   * Writes the source object content to the destination key. When {@code reusedETag} is null the
   * MD5 digest {@code src} computes during the copy becomes the destination ETag; otherwise
   * {@code reusedETag} is stored as-is and {@code src} has digesting switched off, so the content
   * is not re-hashed.
   */
  private CopyResult copyKey(DigestInputStream src, String reusedETag, long srcKeyLen,
      ReplicationConfig replication, Map<String, String> metadata, Map<String, String> tags,
      S3ConditionalRequest.WriteConditions writeConditions) throws IOException {
    final CopyResult copyResult;
    if (endpoint.isDatastreamEnabled() && !(replication != null && replication.getReplicationType() == EC)
        && srcKeyLen > endpoint.getDatastreamMinLength()) {
      perf.appendStreamMode();
      copyResult = ObjectEndpointStreaming.copyKeyWithStream(destinationBucket, destKey, srcKeyLen,
          endpoint.getChunkSize(), replication, metadata, src, reusedETag, perf, startNanos, tags,
          writeConditions);
    } else {
      final OzoneOutputStream destStream = endpoint.openKeyForPut(
          destinationBucket.getVolumeName(), destBucket, destKey, srcKeyLen,
          replication, metadata, tags, writeConditions, false);
      final long copyLength;
      final String eTag;
      try (S3ObjectWriteGuard dest = new S3ObjectWriteGuard(destStream, srcKeyLen, destKey)) {
        long metadataLatencyNs = endpoint.getMetrics().updateCopyKeyMetadataStats(startNanos);
        perf.appendMetaLatencyNanos(metadataLatencyNs);
        copyLength = dest.copyFrom(src, endpoint.getIOBufferSize(srcKeyLen));
        eTag = reusedETag != null ? reusedETag
            : Hex.encodeHexString(src.getMessageDigest().digest());
        dest.getMetadata().put(OzoneConsts.ETAG, eTag);
        dest.markTransferComplete();
      }
      copyResult = new CopyResult(eTag, copyLength, destStream.getModificationTime());
    }
    endpoint.getMetrics().incCopyObjectSuccessLength(copyResult.getSize());
    perf.appendSizeBytes(copyResult.getSize());
    return copyResult;
  }

  private OS3Exception translateOMException(OMException ex, String sourceBucket, String keyForError) {
    if (ex.getResult() == ResultCodes.KEY_NOT_FOUND) {
      return newError(S3ErrorTable.NO_SUCH_KEY, keyForError, ex);
    } else if (ex.getResult() == ResultCodes.BUCKET_NOT_FOUND) {
      return newError(S3ErrorTable.NO_SUCH_BUCKET, sourceBucket, ex);
    } else if (ex.getResult() == ResultCodes.ATOMIC_WRITE_CONFLICT
        || ex.getResult() == ResultCodes.KEY_ALREADY_EXISTS
        || ex.getResult() == ResultCodes.ETAG_MISMATCH
        || ex.getResult() == ResultCodes.ETAG_NOT_AVAILABLE) {
      return newError(PRECOND_FAILED, destKey, ex);
    }
    return newError(destBucket + "/" + destKey, ex);
  }
}
