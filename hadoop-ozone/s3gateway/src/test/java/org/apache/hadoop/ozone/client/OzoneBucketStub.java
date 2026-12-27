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

package org.apache.hadoop.ozone.client;

import static org.apache.hadoop.ozone.OzoneConsts.ETAG;
import static org.apache.hadoop.ozone.OzoneConsts.EXPECTED_GEN_CREATE_IF_ABSENT;
import static org.apache.hadoop.ozone.OzoneConsts.MD5_HASH;
import static org.apache.hadoop.ozone.OzoneConsts.OZONE_URI_DELIMITER;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.LIFECYCLE_CONFIGURATION_NOT_FOUND;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.xml.bind.DatatypeConverter;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.crypto.CipherSuite;
import org.apache.hadoop.crypto.CryptoProtocolVersion;
import org.apache.hadoop.fs.FileEncryptionInfo;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.storage.ByteBufferStreamOutput;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.client.OzoneMultipartUploadPartListParts.PartInfo;
import org.apache.hadoop.ozone.client.io.KeyDataStreamOutput;
import org.apache.hadoop.ozone.client.io.KeyMetadataAware;
import org.apache.hadoop.ozone.client.io.KeyOutputStream;
import org.apache.hadoop.ozone.client.io.OzoneDataStreamOutput;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.ErrorInfo;
import org.apache.hadoop.ozone.om.helpers.LifecycleExpirationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyCommitInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyEntry;
import org.apache.hadoop.ozone.om.helpers.OmLCRule;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;
import org.apache.hadoop.ozone.om.helpers.OmMultipartInfo;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadCompleteInfo;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.apache.ratis.util.function.CheckedRunnable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * In-memory ozone bucket for testing.
 */
public final class OzoneBucketStub extends OzoneBucket {

  private static final Logger LOG = LoggerFactory.getLogger(OzoneBucketStub.class);

  private Map<String, OzoneKeyDetails> keyDetails = new HashMap<>();

  private Map<String, byte[]> keyContents = new HashMap<>();

  private Map<String, MultipartInfoStub> keyToMultipartUpload = new HashMap<>();

  private final Map<String, String> bucketTags = new HashMap<>();

  private Map<String, Map<Integer, Part>> partList = new HashMap<>();

  private ArrayList<OzoneAcl> aclList = new ArrayList<>();
  private ReplicationConfig replicationConfig;
  private Map<String, OzoneLifecycleConfiguration> lifecyclesMap = new HashMap<>();
  private byte[] derivedKey;
  private LifecycleExpirationInfo lifecycleExpiration;
  private long lastGeneration;

  public static Builder newBuilder() {
    return new Builder();
  }

  private OzoneBucketStub(Builder b) {
    super(b);
    this.replicationConfig = super.getReplicationConfig();
  }

  /**
   * Inner builder for OzoneBucketStub.
   */
  public static final class Builder extends OzoneBucket.Builder {

    private Builder() {
    }

    @Override
    public OzoneBucketStub build() {
      return new OzoneBucketStub(this);
    }
  }

  boolean isEmpty() {
    return keyDetails.isEmpty();
  }

  public void setDerivedKey(byte[] key) {
    derivedKey = key == null ? null : key.clone();
  }

  private OzoneOutputStream addDerivedKey(OzoneOutputStream output, boolean requested) {
    if (requested && derivedKey != null) {
      output.setDerivedKey(ByteBuffer.wrap(derivedKey.clone()));
    }
    return output;
  }

  private OzoneDataStreamOutput addDerivedKey(OzoneDataStreamOutput output, boolean requested) {
    if (requested && derivedKey != null) {
      output.setDerivedKey(ByteBuffer.wrap(derivedKey.clone()));
    }
    return output;
  }

  @Override
  public OzoneOutputStream createKey(String key, long size) throws IOException {
    return createKey(key, size,
        ReplicationConfig.fromTypeAndFactor(ReplicationType.RATIS,
        ReplicationFactor.ONE), new HashMap<>());
  }

  @Override
  public OzoneOutputStream createKey(String key, long size,
                                     ReplicationType type,
                                     ReplicationFactor factor,
                                     Map<String, String> metadata)
      throws IOException {
    ReplicationConfig replication = ReplicationConfig.fromTypeAndFactor(type, factor);
    return createKey(key, size, replication, metadata);
  }

  @Override
  public OzoneOutputStream createKey(String key, long size,
      ReplicationConfig rConfig, Map<String, String> metadata,
      Map<String, String> tags)
      throws IOException {
    return createKey(key, size, rConfig, metadata, tags, () -> { });
  }

  private OzoneOutputStream createKey(String key, long size, ReplicationConfig rConfig, Map<String, String> metadata,
      Map<String, String> tags, CheckedRunnable<IOException> preCommit) throws IOException {
    assertDoesNotExist(key + "/");

    final ReplicationConfig repConfig;
    if (rConfig == null) {
      repConfig = getReplicationConfig();
    } else {
      repConfig = rConfig;
    }
    ReplicationConfig finalReplicationCon = repConfig;
    KeyMetadataAwareOutputStream keyOutputStream =
        new KeyMetadataAwareOutputStream(metadata) {
          @Override
          public void close() throws IOException {
            super.close();
            preCommit.run();
            byte[] bytes = toByteArray();
            keyContents.put(key, bytes);
            final long mtime = getModificationTime();
            keyDetails.put(key, new OzoneKeyDetails(
                getVolumeName(),
                getName(),
                key,
                size,
                mtime,
                mtime,
                new ArrayList<>(), finalReplicationCon, getMetadata(), fileEncryptionInfo(),
                () -> readKey(key), true,
                UserGroupInformation.getCurrentUser().getShortUserName(),
                tags, ++lastGeneration
            ));
          }

          @Override
          public Optional<OmKeyCommitInfo> getCommitInfo() {
            return Optional.of(new OmKeyCommitInfo(getModificationTime(), lifecycleExpiration));
          }
        };

    return new OzoneOutputStream(keyOutputStream, null);
  }

  @Override
  @SuppressWarnings("checkstyle:ParameterNumber")
  public OzoneOutputStream createKey(String key, long size, ReplicationConfig rConfig,
      Map<String, String> metadata, Map<String, String> tags, boolean derivedKeyPiggyBacking) throws IOException {
    return addDerivedKey(createKey(key, size, rConfig, metadata, tags), derivedKeyPiggyBacking);
  }

  @Override
  public OzoneOutputStream rewriteKey(String keyName, long size, long existingKeyGeneration,
      ReplicationConfig rConfig, Map<String, String> metadata) throws IOException {
    return rewriteKey(keyName, size, existingKeyGeneration, rConfig, metadata, new HashMap<>());
  }

  @Override
  public OzoneOutputStream rewriteKey(String keyName, long size, long existingKeyGeneration,
      ReplicationConfig rConfig, Map<String, String> metadata, Map<String, String> tags) throws IOException {
    // Like OM, report a changed key as KEY_NOT_FOUND at open and as ATOMIC_WRITE_CONFLICT at commit.
    validateGeneration(keyName, existingKeyGeneration, ResultCodes.KEY_NOT_FOUND);
    return createKey(keyName, size, rConfig, metadata, tags,
        () -> validateGeneration(keyName, existingKeyGeneration, ResultCodes.ATOMIC_WRITE_CONFLICT));
  }

  @Override
  public OzoneDataStreamOutput rewriteStreamKey(String keyName, long size, long existingKeyGeneration,
      ReplicationConfig rConfig, Map<String, String> metadata, Map<String, String> tags) throws IOException {
    validateGeneration(keyName, existingKeyGeneration, ResultCodes.KEY_NOT_FOUND);
    return createStreamKey(keyName, size, rConfig, metadata, tags,
        () -> validateGeneration(keyName, existingKeyGeneration, ResultCodes.ATOMIC_WRITE_CONFLICT));
  }

  private void validateGeneration(String keyName, long expected, ResultCodes failure) throws OMException {
    OzoneKeyDetails existing = keyDetails.get(keyName);
    if (existing == null || existing.getGeneration() != expected) {
      throw new OMException("Generation mismatch", failure);
    }
  }

  @Override
  public OzoneOutputStream createKeyIfNotExists(String keyName, long size,
      ReplicationConfig rConfig, Map<String, String> metadata,
      Map<String, String> tags) throws IOException {
    if (keyDetails.containsKey(keyName)) {
      throw new OMException("Key already exists",
          ResultCodes.KEY_ALREADY_EXISTS);
    }
    return createKey(keyName, size, rConfig, metadata, tags);
  }

  @Override
  @SuppressWarnings("checkstyle:ParameterNumber")
  public OzoneOutputStream createKeyIfNotExists(String keyName, long size, ReplicationConfig rConfig,
      Map<String, String> metadata, Map<String, String> tags, boolean derivedKeyPiggyBacking) throws IOException {
    return addDerivedKey(createKeyIfNotExists(keyName, size, rConfig, metadata, tags), derivedKeyPiggyBacking);
  }

  @Override
  public OzoneOutputStream createKeyIfNoneMatch(String keyName, long size, String excludedETag,
      ReplicationConfig rConfig, Map<String, String> metadata, Map<String, String> tags,
      boolean derivedKeyPiggyBacking) throws IOException {
    validateIfNoneMatch(keyName, excludedETag);
    return addDerivedKey(createKey(keyName, size, rConfig, metadata, tags), derivedKeyPiggyBacking);
  }

  @Override
  public OzoneDataStreamOutput createStreamKeyIfNoneMatch(String keyName, long size, String excludedETag,
      ReplicationConfig rConfig, Map<String, String> metadata, Map<String, String> tags,
      boolean derivedKeyPiggyBacking) throws IOException {
    validateIfNoneMatch(keyName, excludedETag);
    return addDerivedKey(createStreamKey(keyName, size, rConfig, metadata, tags), derivedKeyPiggyBacking);
  }

  private void validateIfNoneMatch(String keyName, String excludedETag) throws OMException {
    OzoneKeyDetails existing = keyDetails.get(keyName);
    if (excludedETag != null && existing != null && existing.isEtagEquals(excludedETag)) {
      throw new OMException("ETag matches If-None-Match", ResultCodes.KEY_ALREADY_EXISTS);
    }
  }

  @Override
  public OzoneOutputStream rewriteKeyIfMatch(String keyName, long size,
      String expectedETag, ReplicationConfig rConfig,
      Map<String, String> metadata, Map<String, String> tags)
      throws IOException {
    OzoneKeyDetails existing = keyDetails.get(keyName);
    if (existing == null) {
      throw new OMException("Key not found for If-Match",
          ResultCodes.KEY_NOT_FOUND);
    }
    if (!existing.hasEtag()) {
      throw new OMException("Key does not have an ETag",
          ResultCodes.ETAG_NOT_AVAILABLE);
    }
    if (!existing.isEtagEquals(expectedETag)) {
      throw new OMException("ETag mismatch",
          ResultCodes.ETAG_MISMATCH);
    }
    return createKey(keyName, size, rConfig, metadata, tags);
  }

  @Override
  @SuppressWarnings("checkstyle:ParameterNumber")
  public OzoneOutputStream rewriteKeyIfMatch(String keyName, long size, String expectedETag,
      ReplicationConfig rConfig, Map<String, String> metadata, Map<String, String> tags,
      boolean derivedKeyPiggyBacking) throws IOException {
    return addDerivedKey(rewriteKeyIfMatch(keyName, size, expectedETag, rConfig, metadata, tags),
        derivedKeyPiggyBacking);
  }

  @Override
  public OzoneDataStreamOutput createStreamKey(String key, long size,
                                               ReplicationConfig rConfig,
                                               Map<String, String> keyMetadata,
                                               Map<String, String> tags)
      throws IOException {
    return createStreamKey(key, size, rConfig, keyMetadata, tags, () -> { });
  }

  private OzoneDataStreamOutput createStreamKey(String key, long size, ReplicationConfig rConfig,
      Map<String, String> keyMetadata, Map<String, String> tags, CheckedRunnable<IOException> preCommit)
      throws IOException {
    assertDoesNotExist(key + "/");

    ByteBufferStreamOutput byteBufferStreamOutput =
        new KeyMetadataAwareByteBufferStreamOutput(keyMetadata) {

          private final ByteBuffer buffer = ByteBuffer.allocate((int) size);

          @Override
          public void close() throws IOException {
            super.close();
            preCommit.run();

            buffer.flip();
            byte[] bytes1 = new byte[buffer.remaining()];
            buffer.get(bytes1);
            keyContents.put(key, bytes1);

            Map<String, String> objectMetadata = keyMetadata == null ?
                new HashMap<>() : keyMetadata;

            final long mtime = getModificationTime();
            keyDetails.put(key, new OzoneKeyDetails(
                getVolumeName(),
                getName(),
                key,
                size,
                mtime,
                mtime,
                new ArrayList<>(), rConfig, objectMetadata, fileEncryptionInfo(),
                () -> readKey(key), true,
                UserGroupInformation.getCurrentUser().getShortUserName(),
                tags, ++lastGeneration
            ));
          }

          @Override
          public void write(ByteBuffer b, int off, int len)
              throws IOException {
            byte[] bytes = new byte[len];
            b.get(bytes, off, len);
            buffer.put(bytes);
          }

          @Override
          public void flush() throws IOException {
          }

          @Override
          public Optional<OmKeyCommitInfo> getCommitInfo() {
            return Optional.of(new OmKeyCommitInfo(getModificationTime(), lifecycleExpiration));
          }
        };

    return new OzoneDataStreamOutputStub(byteBufferStreamOutput, key + size);
  }

  @Override
  @SuppressWarnings("checkstyle:ParameterNumber")
  public OzoneDataStreamOutput createStreamKey(String key, long size,
      ReplicationConfig rConfig, Map<String, String> keyMetadata,
      Map<String, String> tags, boolean derivedKeyPiggyBacking) throws IOException {
    return addDerivedKey(createStreamKey(key, size, rConfig, keyMetadata, tags), derivedKeyPiggyBacking);
  }

  @Override
  @SuppressWarnings("checkstyle:ParameterNumber")
  public OzoneDataStreamOutput createStreamKeyIfNotExists(String key, long size,
      ReplicationConfig rConfig, Map<String, String> keyMetadata,
      Map<String, String> tags, boolean derivedKeyPiggyBacking) throws IOException {
    return addDerivedKey(createStreamKeyIfNotExists(key, size, rConfig, keyMetadata, tags), derivedKeyPiggyBacking);
  }

  @Override
  @SuppressWarnings("checkstyle:ParameterNumber")
  public OzoneDataStreamOutput rewriteStreamKeyIfMatch(String key, long size,
      String expectedETag, ReplicationConfig rConfig, Map<String, String> keyMetadata,
      Map<String, String> tags, boolean derivedKeyPiggyBacking) throws IOException {
    return addDerivedKey(rewriteStreamKeyIfMatch(key, size, expectedETag, rConfig, keyMetadata, tags),
        derivedKeyPiggyBacking);
  }

  @Override
  public OzoneDataStreamOutput createMultipartStreamKey(String key, long size,
      int partNumber, String uploadID, boolean derivedKeyPiggyBacking) throws IOException {
    return addDerivedKey(createMultipartStreamKey(key, size, partNumber, uploadID), derivedKeyPiggyBacking);
  }

  @Override
  public OzoneDataStreamOutput createStreamKeyIfNotExists(String key, long size,
      ReplicationConfig rConfig, Map<String, String> keyMetadata,
      Map<String, String> tags) throws IOException {
    if (keyDetails.containsKey(key)) {
      throw new OMException("Key already exists",
          ResultCodes.KEY_ALREADY_EXISTS);
    }
    return createStreamKey(key, size, rConfig, keyMetadata, tags);
  }

  @Override
  public OzoneDataStreamOutput rewriteStreamKeyIfMatch(String key, long size,
      String expectedETag, ReplicationConfig rConfig,
      Map<String, String> keyMetadata, Map<String, String> tags)
      throws IOException {
    OzoneKeyDetails existing = keyDetails.get(key);
    if (existing == null) {
      throw new OMException("Key not found for If-Match",
          ResultCodes.KEY_NOT_FOUND);
    }
    if (!existing.hasEtag()) {
      throw new OMException("Key does not have an ETag",
          ResultCodes.ETAG_NOT_AVAILABLE);
    }
    if (!existing.isEtagEquals(expectedETag)) {
      throw new OMException("ETag mismatch",
          ResultCodes.ETAG_MISMATCH);
    }
    return createStreamKey(key, size, rConfig, keyMetadata, tags);
  }

  @Override
  public OzoneDataStreamOutput createMultipartStreamKey(String key,
                                                        long size,
                                                        int partNumber,
                                                        String uploadID)
      throws IOException {
    MultipartInfoStub multipartInfo = keyToMultipartUpload.get(key);
    if (multipartInfo == null || !multipartInfo.getUploadId().equals(uploadID)) {
      throw new OMException(ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR);
    } else {
      if (isECMultipartUpload(multipartInfo)) {
        OzoneOutputStream outputStream =
            createMultipartKey(key, size, partNumber, uploadID);
        return new OzoneDataStreamOutputStub(outputStream, key + size);
      }

      ByteBufferStreamOutput byteBufferStreamOutput =
          new KeyMetadataAwareByteBufferStreamOutput(new HashMap<>()) {
            private final ByteBuffer buffer = ByteBuffer.allocate(1024 * 1024);

            @Override
            public void close() throws IOException {
              super.close();

              int position = buffer.position();
              buffer.flip();
              byte[] bytes = new byte[position];
              buffer.get(bytes);

              Part part = new Part(key + size, bytes,
                  getMetadata().get(ETAG), getModificationTime());
              if (partList.get(key) == null) {
                Map<Integer, Part> parts = new TreeMap<>();
                parts.put(partNumber, part);
                partList.put(key, parts);
              } else {
                partList.get(key).put(partNumber, part);
              }
            }

            @Override
            public void write(ByteBuffer b, int off, int len)
                throws IOException {
              byte[] bytes = new byte[len];
              b.get(bytes, off, len);
              buffer.put(bytes);
            }

          };

      return new OzoneDataStreamOutputStub(byteBufferStreamOutput, key + size);
    }
  }

  private boolean isECMultipartUpload(MultipartInfoStub multipartInfo) {
    ReplicationConfig config = multipartInfo.getReplicationConfig();
    return config != null &&
        config.getReplicationType() == HddsProtos.ReplicationType.EC;
  }

  @Override
  public OzoneInputStream readKey(String key) throws IOException {
    return new OzoneInputStream(new ByteArrayInputStream(keyContents.get(key)));
  }

  @Override
  public OzoneKeyDetails getKey(String key) throws IOException {
    if (keyDetails.containsKey(key)) {
      return keyDetails.get(key);
    } else {
      throw new OMException(ResultCodes.KEY_NOT_FOUND);
    }
  }

  @Override
  public OzoneKey headObject(String key) throws IOException {
    return headObject(key, 0);
  }

  /**
   * Returns metadata for a completed multipart part when {@code partNumber > 0}.
   */
  public OzoneKey headObject(String key, int partNumber) throws IOException {
    OzoneKeyDetails ozoneKeyDetails = getKey(key);
    if (partNumber <= 0) {
      return toHeadOzoneKey(ozoneKeyDetails, ozoneKeyDetails.getDataSize());
    }

    Map<Integer, Part> parts = partList.get(key);
    if (parts == null || !parts.containsKey(partNumber)) {
      throw new OMException("Invalid part number " + partNumber,
          ResultCodes.INVALID_PART);
    }
    return toHeadOzoneKey(ozoneKeyDetails, parts.get(partNumber).getContent().length);
  }

  /**
   * Returns part numbers and sizes for a completed multipart object from stub state.
   */
  public NavigableMap<Integer, Long> getCompletedMultipartPartSizes(String key)
      throws IOException {
    getKey(key);
    Map<Integer, Part> parts = partList.get(key);
    if (parts == null || parts.isEmpty()) {
      return Collections.emptyNavigableMap();
    }
    NavigableMap<Integer, Long> partSizes = new TreeMap<>();
    for (Map.Entry<Integer, Part> partEntry : parts.entrySet()) {
      partSizes.put(partEntry.getKey(), (long) partEntry.getValue().getContent().length);
    }
    return partSizes;
  }

  /**
   * Test-only helper to add key metadata for compatibility tests.
   */
  public void putKeyMetadataForTest(String key, String metadataKey, String metadataValue)
      throws IOException {
    OzoneKeyDetails details = getKey(key);
    Map<String, String> metadata = new HashMap<>(details.getMetadata());
    metadata.put(metadataKey, metadataValue);
    replaceKey(details, metadata, details.getTags());
  }

  private void replaceKey(OzoneKeyDetails details, Map<String, String> metadata, Map<String, String> tags) {
    keyDetails.put(details.getName(), new OzoneKeyDetails(
        details.getVolumeName(),
        details.getBucketName(),
        details.getName(),
        details.getDataSize(),
        details.getCreationTime().toEpochMilli(),
        details.getModificationTime().toEpochMilli(),
        details.getOzoneKeyLocations(),
        details.getReplicationConfig(),
        metadata,
        details.getFileEncryptionInfo(),
        () -> readKey(details.getName()),
        details.isFile(),
        details.getOwner(),
        tags,
        ++lastGeneration));
  }

  private OzoneKey toHeadOzoneKey(OzoneKeyDetails details, long dataSize) {
    // like OzoneKey.fromKeyInfo, keep the encryption key name of an encrypted key
    return new OzoneKeyDetails(details.getVolumeName(),
        details.getBucketName(),
        details.getName(),
        dataSize,
        details.getCreationTime().toEpochMilli(),
        details.getModificationTime().toEpochMilli(),
        new ArrayList<>(),
        details.getReplicationConfig(),
        details.getMetadata(),
        details.getFileEncryptionInfo(),
        () -> readKey(details.getName()),
        details.isFile(),
        details.getOwner(),
        details.getTags());
  }

  /** Like OM, a file in an encrypted bucket is encrypted with the bucket key. */
  private FileEncryptionInfo fileEncryptionInfo() {
    return getEncryptionKeyName() == null ? null : new FileEncryptionInfo(CipherSuite.AES_CTR_NOPADDING,
        CryptoProtocolVersion.ENCRYPTION_ZONES, new byte[16], new byte[16], getEncryptionKeyName(), "v1");
  }

  @Override
  public Iterator<? extends OzoneKey> listKeys(String keyPrefix) {
    Map<String, OzoneKey> sortedKey = new TreeMap<String, OzoneKey>(keyDetails);
    return sortedKey.values()
        .stream()
        .filter(key -> key.getName().startsWith(keyPrefix))
        .collect(Collectors.toList())
        .iterator();
  }

  @Override
  public Iterator<? extends OzoneKey> listKeys(String keyPrefix,
      String prevKey) {
    Map<String, OzoneKey> sortedKey = new TreeMap<String, OzoneKey>(keyDetails);
    return sortedKey.values()
        .stream()
        .filter(key -> key.getName().compareTo(prevKey) > 0)
        .filter(key -> key.getName().startsWith(keyPrefix))
        .collect(Collectors.toList())
        .iterator();
  }

  @Override
  public Iterator<? extends OzoneKey> listKeys(String keyPrefix,
      String prevKey, boolean shallow) throws IOException {
    if (!shallow) {
      return prevKey == null ? listKeys(keyPrefix)
          : listKeys(keyPrefix, prevKey);
    }

    Map<String, OzoneKey> sortedKey = new TreeMap<>(keyDetails);
    List<OzoneKey> ozoneKeys = sortedKey.values()
        .stream()
        .filter(key -> key.getName().startsWith(keyPrefix))
        .map(key -> {
          String[] res = key.getName().split(OZONE_URI_DELIMITER);
          String newKeyName;
          if (res.length < 2) {
            newKeyName = key.getName();
          } else if (res.length == 2) {
            newKeyName = res[0] + OZONE_URI_DELIMITER + res[1];
          } else {
            newKeyName =
                res[0] + OZONE_URI_DELIMITER + res[1] + OZONE_URI_DELIMITER;
          }
          return new OzoneKey(key.getVolumeName(),
              key.getBucketName(), newKeyName,
              key.getDataSize(),
              key.getCreationTime().getEpochSecond() * 1000,
              key.getModificationTime().getEpochSecond() * 1000,
              key.getReplicationConfig(), key.isFile(), key.getOwner());
        }).collect(Collectors.toList());

    if (prevKey != null) {
      return ozoneKeys.stream()
          .filter(key -> key.getName().compareTo(prevKey) > 0)
          .collect(Collectors.toList())
          .iterator();
    }
    return ozoneKeys.iterator();
  }

  @Override
  public void deleteKey(String key) throws IOException {
    keyDetails.remove(key);
  }

  public void deleteKey(String key, String expectedETag) throws IOException {
    if (expectedETag == null) {
      deleteKey(key);
      return;
    }
    OzoneKeyDetails existing = keyDetails.get(key);
    if (existing == null) {
      throw new OMException("Key not found for If-Match",
          ResultCodes.KEY_NOT_FOUND);
    }
    if (!"*".equals(expectedETag)) {
      if (!existing.hasEtag()) {
        throw new OMException("Key does not have an ETag",
            ResultCodes.ETAG_NOT_AVAILABLE);
      }
      if (!existing.isEtagEquals(expectedETag)) {
        throw new OMException("ETag mismatch",
            ResultCodes.ETAG_MISMATCH);
      }
    }
    deleteKey(key);
  }

  @Override
  public Map<String, ErrorInfo> deleteKeys(List<String> keyList, boolean quiet) throws IOException {
    Map<String, ErrorInfo> keyErrorMap = new HashMap<>();
    for (String key : keyList) {
      if (keyDetails.remove(key) == null) {
        keyErrorMap.put(key, new ErrorInfo("KEY_NOT_FOUND", "Key does not exist"));
      }
    }
    return keyErrorMap;
  }

  @Override
  public Map<Integer, ErrorInfo> deleteKeyEntries(List<OmKeyEntry> entries, boolean quiet) throws IOException {
    Map<Integer, ErrorInfo> errors = new HashMap<>();
    // Apply the batch to the in-memory bucket in order so duplicate keys observe earlier deletes.
    for (int i = 0; i < entries.size(); i++) {
      OmKeyEntry key = entries.get(i);
      try {
        deleteKey(key.getKey(), key.getExpectedETag());
      } catch (OMException ex) {
        errors.put(i, new ErrorInfo(ex.getResult().name(), ex.getMessage()));
      }
    }
    return errors;
  }

  @Override
  public void renameKey(String fromKeyName, String toKeyName)
      throws IOException {
    throw new UnsupportedOperationException();
  }

  @Override
  public OmMultipartInfo initiateMultipartUpload(String keyName,
                                                 ReplicationType type,
                                                 ReplicationFactor factor)
      throws IOException {
    return initiateMultipartUpload(keyName, ReplicationConfig.fromTypeAndFactor(type, factor),
        Collections.emptyMap());
  }

  @Override
  public OmMultipartInfo initiateMultipartUpload(String keyName,
      ReplicationConfig repConfig) throws IOException {
    return initiateMultipartUpload(keyName, repConfig, Collections.emptyMap());
  }

  @Override
  public OmMultipartInfo initiateMultipartUpload(String keyName,
       ReplicationConfig config, Map<String, String> metadata, Map<String, String> tags)
      throws IOException {
    String uploadID = UUID.randomUUID().toString();
    keyToMultipartUpload.put(keyName,
        new MultipartInfoStub(uploadID, config, metadata, tags));
    return new OmMultipartInfo(getVolumeName(), getName(), keyName, uploadID);
  }

  @Override
  public OzoneOutputStream createMultipartKey(String key, long size,
                                              int partNumber, String uploadID)
      throws IOException {
    MultipartInfoStub multipartInfo = keyToMultipartUpload.get(key);
    if (multipartInfo == null || !multipartInfo.getUploadId().equals(uploadID)) {
      throw new OMException(ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR);
    } else {
      KeyMetadataAwareOutputStream keyOutputStream =
          new KeyMetadataAwareOutputStream((int) size, new HashMap<>()) {
            @Override
            public void close() throws IOException {
              super.close();
              byte[] bytes = toByteArray();
              String eTag = getMetadata().get(ETAG);
              Part part = new Part(key + size, bytes, eTag, getModificationTime());
              if (partList.get(key) == null) {
                Map<Integer, Part> parts = new TreeMap<>();
                parts.put(partNumber, part);
                partList.put(key, parts);
              } else {
                partList.get(key).put(partNumber, part);
              }
            }
          };
      return new OzoneOutputStreamStub(keyOutputStream, key + size);
    }
  }

  @Override
  public OzoneOutputStream createMultipartKey(String key, long size, int partNumber, String uploadID,
      boolean derivedKeyPiggyBacking) throws IOException {
    return addDerivedKey(createMultipartKey(key, size, partNumber, uploadID), derivedKeyPiggyBacking);
  }

  @Override
  public OmMultipartUploadCompleteInfo completeMultipartUpload(String key,
      String uploadID, Map<Integer, String> partsMap) throws IOException {

    if (keyToMultipartUpload.get(key) == null) {
      throw new OMException(ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR);
    } else {
      final Map<Integer, Part> partsList = partList.get(key);
      Map<Integer, Part> completedParts = new TreeMap<>();

      ByteArrayOutputStream output = new ByteArrayOutputStream();

      int prevPartNumber = 0;
      for (Map.Entry<Integer, String> part: partsMap.entrySet()) {
        int currentPartNumber = part.getKey();
        if (currentPartNumber <= prevPartNumber) {
          throw new OMException(OMException.ResultCodes.INVALID_PART_ORDER);
        }
        prevPartNumber = currentPartNumber;
      }
      for (Map.Entry<Integer, String> part: partsMap.entrySet()) {
        Part recordedPart = partsList.get(part.getKey());
        if (recordedPart == null ||
            !recordedPart.getETag().equals(part.getValue())) {
          throw new OMException(ResultCodes.INVALID_PART);
        } else {
          output.write(recordedPart.getContent());
          completedParts.put(completedParts.size() + 1, recordedPart);
        }
        keyContents.put(key, output.toByteArray());
      }

      partList.put(key, completedParts);
      Map<String, String> metadata = new HashMap<>(keyToMultipartUpload.get(key).getMetadata());
      metadata.put(ETAG, DigestUtils.sha256Hex(output.toByteArray()) + "-" + partsMap.size());

      keyDetails.put(key, new OzoneKeyDetails(
          getVolumeName(),
          getName(),
          key,
          keyContents.get(key) != null ? keyContents.get(key).length : 0,
          System.currentTimeMillis(),
          System.currentTimeMillis(),
          new ArrayList<>(), getReplicationConfig(),
          metadata, fileEncryptionInfo(),
          () -> readKey(key), true,
          UserGroupInformation.getCurrentUser().getShortUserName(),
          keyToMultipartUpload.get(key).getTags(), ++lastGeneration
      ));
    }

    return new OmMultipartUploadCompleteInfo(getVolumeName(), getName(), key,
        DigestUtils.sha256Hex(key));
  }

  @Override
  public OmMultipartUploadCompleteInfo completeMultipartUpload(String key, String uploadID,
      Map<Integer, String> partsMap, Long expectedDataGeneration, String expectedETag, String excludedETag)
      throws IOException {
    validateIfNoneMatch(key, excludedETag);
    return completeMultipartUpload(key, uploadID, partsMap, expectedDataGeneration, expectedETag);
  }

  @Override
  public OmMultipartUploadCompleteInfo completeMultipartUpload(String key,
      String uploadID, Map<Integer, String> partsMap,
      Long expectedDataGeneration, String expectedETag) throws IOException {
    // Handle If-None-Match: * (expectedDataGeneration == 0 means create-if-absent)
    if (expectedDataGeneration != null &&
        expectedDataGeneration == EXPECTED_GEN_CREATE_IF_ABSENT) {
      if (keyContents.containsKey(key)) {
        throw new OMException("Key already exists", ResultCodes.KEY_ALREADY_EXISTS);
      }
    }

    // Handle If-Match: <etag>
    if (expectedETag != null) {
      OzoneKeyDetails existingKey = keyDetails.get(key);
      if (existingKey == null) {
        throw new OMException("Key not found", ResultCodes.KEY_NOT_FOUND);
      }
      // Stub doesn't track ETag, so we just delegate
    }

    return completeMultipartUpload(key, uploadID, partsMap);
  }

  @Override
  public void abortMultipartUpload(String keyName, String uploadID) throws
      IOException {
    if (keyToMultipartUpload.get(keyName) == null) {
      throw new OMException(ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR);
    } else {
      keyToMultipartUpload.remove(keyName);
    }
  }

  @Override
  public OzoneMultipartUploadPartListParts listParts(String key,
      String uploadID, int partNumberMarker, int maxParts) throws IOException {
    if (keyToMultipartUpload.get(key) == null) {
      throw new OMException(ResultCodes.NO_SUCH_MULTIPART_UPLOAD_ERROR);
    }
    List<PartInfo> partInfoList = new ArrayList<>();

    if (partList.get(key) == null) {
      return new OzoneMultipartUploadPartListParts(
          RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE),
          0, false);
    } else {
      Map<Integer, Part> partMap = partList.get(key);
      Iterator<Map.Entry<Integer, Part>> partIterator =
          partMap.entrySet().iterator();

      int count = 0;
      int nextPartNumberMarker = 0;
      boolean truncated = false;
      MessageDigest eTagProvider;
      try {
        eTagProvider = MessageDigest.getInstance(MD5_HASH);
      } catch (NoSuchAlgorithmException e) {
        throw new RuntimeException(e);
      }
      while (count < maxParts && partIterator.hasNext()) {
        Map.Entry<Integer, Part> partEntry = partIterator.next();
        nextPartNumberMarker = partEntry.getKey();
        if (partEntry.getKey() > partNumberMarker) {
          PartInfo partInfo = new PartInfo(partEntry.getKey(),
              partEntry.getValue().getPartName(),
              partEntry.getValue().getModificationTime(), partEntry.getValue().getContent().length,
              DatatypeConverter.printHexBinary(eTagProvider.digest(partEntry
                  .getValue().getContent())).toLowerCase());
          partInfoList.add(partInfo);
          count++;
        }
      }

      if (partIterator.hasNext()) {
        truncated = true;
      } else {
        truncated = false;
        nextPartNumberMarker = 0;
      }

      OzoneMultipartUploadPartListParts ozoneMultipartUploadPartListParts =
          new OzoneMultipartUploadPartListParts(replicationConfig,
              nextPartNumberMarker, truncated);
      ozoneMultipartUploadPartListParts.addAllParts(partInfoList);

      return ozoneMultipartUploadPartListParts;

    }
  }

  @Override
  public List<OzoneAcl> getAcls() throws IOException {
    return (List<OzoneAcl>)aclList.clone();
  }

  @Override
  public boolean removeAcl(OzoneAcl removeAcl) throws IOException {
    return aclList.remove(removeAcl);
  }

  @Override
  public boolean addAcl(OzoneAcl addAcl) throws IOException {
    return aclList.add(addAcl);
  }

  @Override
  public boolean setAcl(List<OzoneAcl> acls) throws IOException {
    aclList.clear();
    return aclList.addAll(acls);
  }

  @Override
  public Map<String, String> getObjectTagging(String keyName) throws IOException {
    if (keyDetails.containsKey(keyName)) {
      OzoneKeyDetails ozoneKeyDetails = keyDetails.get(keyName);
      return ozoneKeyDetails.getTags();
    } else {
      throw new OMException(ResultCodes.KEY_NOT_FOUND);
    }
  }

  @Override
  public void putObjectTagging(String keyName, Map<String, String> tags) throws IOException {
    if (keyDetails.containsKey(keyName)) {
      OzoneKeyDetails ozoneKeyDetails = keyDetails.get(keyName);
      replaceKey(ozoneKeyDetails, ozoneKeyDetails.getMetadata(), tags);
    } else {
      throw new OMException(ResultCodes.KEY_NOT_FOUND);
    }
  }

  @Override
  public void deleteObjectTagging(String keyName) throws IOException {
    if (keyDetails.containsKey(keyName)) {
      OzoneKeyDetails ozoneKeyDetails = keyDetails.get(keyName);
      replaceKey(ozoneKeyDetails, ozoneKeyDetails.getMetadata(), new HashMap<>());
    } else {
      throw new OMException(ResultCodes.KEY_NOT_FOUND);
    }
  }

  @Override
  public Map<String, String> getBucketTagging() throws IOException {
    return Collections.unmodifiableMap(bucketTags);
  }

  @Override
  public void putBucketTagging(Map<String, String> tags) throws IOException {
    bucketTags.clear();
    if (tags != null) {
      bucketTags.putAll(tags);
    }
  }

  @Override
  public void deleteBucketTagging() throws IOException {
    bucketTags.clear();
  }

  /**
   * Class used to hold part information in a upload part request.
   */
  public static class Part {
    private String partName;
    private byte[] content;
    private String eTag;
    private long modificationTime;

    public Part(String name, byte[] data, String eTag, long modificationTime) {
      this.partName = name;
      this.content = data.clone();
      this.eTag = eTag;
      this.modificationTime = modificationTime;
    }

    public long getModificationTime() {
      return modificationTime;
    }

    public String getPartName() {
      return partName;
    }

    public byte[] getContent() {
      return content.clone();
    }

    public String getETag() {
      return eTag;
    }

  }

  @Override
  public void setReplicationConfig(ReplicationConfig replicationConfig) {
    this.replicationConfig = replicationConfig;
  }

  @Override
  public ReplicationConfig getReplicationConfig() {
    return this.replicationConfig;
  }

  @Override
  public void createDirectory(String keyName) throws IOException {
    assertDoesNotExist(StringUtils.stripEnd(keyName, "/"));

    LOG.info("createDirectory({})", keyName);
    keyDetails.put(keyName, new OzoneKeyDetails(
        getVolumeName(),
        getName(),
        keyName,
        0,
        System.currentTimeMillis(),
        System.currentTimeMillis(),
        new ArrayList<>(), replicationConfig, new HashMap<>(), null,
        () -> readKey(keyName), false,
        UserGroupInformation.getCurrentUser().getShortUserName(),
        Collections.emptyMap(), ++lastGeneration));
  }

  private void assertDoesNotExist(String keyName) throws OMException {
    if (keyDetails.get(keyName) != null) {
      throw new OMException("already exists", ResultCodes.FILE_ALREADY_EXISTS);
    }
  }

  /** Sets the lifecycle expiration that OM would return on commit for keys written to this bucket. */
  public void setLifecycleExpiration(LifecycleExpirationInfo lifecycleExpiration) {
    this.lifecycleExpiration = lifecycleExpiration;
  }

  @Override
  public void setLifecycleConfiguration(
      OmLifecycleConfiguration lifecycleConfiguration) throws IOException {
    lifecyclesMap.put(lifecycleConfiguration.getBucket(),
        toOzoneLifecycleConfiguration(lifecycleConfiguration));
  }

  @Override
  public OzoneLifecycleConfiguration getLifecycleConfiguration() throws IOException {
    OzoneLifecycleConfiguration lcc = lifecyclesMap.get(getName());
    if (lcc == null) {
      throw new OMException("Lifecycle configuration not found",
          LIFECYCLE_CONFIGURATION_NOT_FOUND);
    }
    return lcc;
  }

  @Override
  public void deleteLifecycleConfiguration()
      throws IOException {
    if (!lifecyclesMap.containsKey(getName())) {
      throw new OMException("Lifecycle configurations does not exist",
          OMException.ResultCodes.LIFECYCLE_CONFIGURATION_NOT_FOUND);
    }
    lifecyclesMap.remove(getName());
  }

  private static OzoneLifecycleConfiguration toOzoneLifecycleConfiguration(
      OmLifecycleConfiguration omLifecycleConfiguration) {
    List<OzoneLifecycleConfiguration.OzoneLCRule> rules = new ArrayList<>();

    for (OmLCRule r: omLifecycleConfiguration.getRules()) {
      OzoneLifecycleConfiguration.OzoneLCExpiration e = null;
      OzoneLifecycleConfiguration.OzoneLCAbortIncompleteMultipartUpload a = null;
      OzoneLifecycleConfiguration.OzoneLCFilter f = null;

      if (r.getExpiration() != null) {
        e = new OzoneLifecycleConfiguration.OzoneLCExpiration(
            r.getExpiration().getDays(), r.getExpiration().getDate());
      }
      if (r.getAbortIncompleteMultipartUpload() != null) {
        a = new OzoneLifecycleConfiguration.OzoneLCAbortIncompleteMultipartUpload(
            r.getAbortIncompleteMultipartUpload().getDaysAfterInitiation());
      }
      if (r.getFilter() != null) {
        OzoneLifecycleConfiguration.LifecycleAndOperator andOperator = null;
        if (r.getFilter().getAndOperator() != null) {
          andOperator = new OzoneLifecycleConfiguration.LifecycleAndOperator(r.getFilter().getAndOperator()
              .getTags(), r.getFilter().getAndOperator().getPrefix());
        }
        f = new OzoneLifecycleConfiguration.OzoneLCFilter(
            r.getFilter().getPrefix(), r.getFilter().getTag(), andOperator);
      }

      rules.add(new OzoneLifecycleConfiguration.OzoneLCRule(r.getId(),
          r.getEffectivePrefix(), (r.isEnabled() ? "Enabled" : "Disabled"), e, a, f));
    }

    return new OzoneLifecycleConfiguration(
        omLifecycleConfiguration.getVolume(),
        omLifecycleConfiguration.getBucket(),
        omLifecycleConfiguration.getCreationTime(), rules);
  }

  /**
   * ByteArrayOutputStream stub with metadata and support for pre-commit hooks.
   * This extends KeyOutputStream to allow OzoneOutputStream.getKeyOutputStream() to return a non-null value
   * and supports pre-commit hooks like Content-MD5 validation.
   */
  public static class KeyMetadataAwareOutputStream extends KeyOutputStream implements KeyMetadataAware {
    private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    private final Map<String, String> metadata;
    private List<CheckedRunnable<IOException>> preCommits = Collections.emptyList();
    private long modificationTime;

    public KeyMetadataAwareOutputStream(Map<String, String> metadata) {
      super(null, null);
      this.metadata = metadata;
    }

    public KeyMetadataAwareOutputStream(int size,
                                        Map<String, String> metadata) {
      super(null, null);
      this.metadata = metadata;
    }

    @Override
    public void write(int b) throws IOException {
      buffer.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      buffer.write(b, off, len);
    }

    @Override
    public void flush() throws IOException {
      buffer.flush();
    }

    @Override
    public void close() throws IOException {
      // Run pre-commit hooks before closing (e.g., Content-MD5 validation)
      for (CheckedRunnable<IOException> preCommit : preCommits) {
        preCommit.run();
      }
      modificationTime = Time.now();
      buffer.close();
    }

    @Override
    public long getModificationTime() {
      return modificationTime;
    }

    @Override
    public Optional<OmKeyCommitInfo> getCommitInfo() {
      return Optional.empty();
    }

    @Override
    public void setPreCommits(List<CheckedRunnable<IOException>> preCommits) {
      this.preCommits = preCommits != null ? preCommits : Collections.emptyList();
    }

    public byte[] toByteArray() {
      return buffer.toByteArray();
    }

    @Override
    public Map<String, String> getMetadata() {
      return metadata;
    }
  }

  /**
   * ByteBufferOutputStream stub with metadata and support for pre-commit hooks.
   * This extends KeyDataStreamOutput to allow OzoneDataStreamOutput.getKeyDataStreamOutput() to return a non-null value
   * and supports pre-commit hooks like Content-MD5 validation.
   */
  public static class KeyMetadataAwareByteBufferStreamOutput
      extends KeyDataStreamOutput implements KeyMetadataAware {

    private final Map<String, String> metadata;
    private List<CheckedRunnable<IOException>> preCommits = Collections.emptyList();
    private long modificationTime;

    public KeyMetadataAwareByteBufferStreamOutput(
        Map<String, String> metadata) {
      super();
      this.metadata = metadata;
    }

    @Override
    public void write(ByteBuffer buffer, int off, int len) throws IOException {

    }

    @Override
    public void flush() throws IOException {

    }

    @Override
    public void close() throws IOException {
      for (CheckedRunnable<IOException> preCommit : preCommits) {
        preCommit.run();
      }
      modificationTime = Time.now();
    }

    @Override
    public long getModificationTime() {
      return modificationTime;
    }

    @Override
    public Optional<OmKeyCommitInfo> getCommitInfo() {
      return Optional.empty();
    }

    @Override
    public void hflush() {

    }

    @Override
    public void hsync() throws IOException {

    }

    @Override
    public void setPreCommits(List<CheckedRunnable<IOException>> preCommits) {
      this.preCommits = preCommits != null ? preCommits : Collections.emptyList();
    }

    @Override
    public Map<String, String> getMetadata() {
      return metadata;
    }
  }

  /**
   * Multipart upload stub to store MPU related information.
   */
  private static class MultipartInfoStub {

    private final String uploadId;
    private final ReplicationConfig replicationConfig;
    private final Map<String, String> metadata;
    private final Map<String, String> tags;

    MultipartInfoStub(String uploadId, ReplicationConfig replicationConfig,
                      Map<String, String> metadata, Map<String, String> tags) {
      this.uploadId = uploadId;
      this.replicationConfig = replicationConfig;
      this.metadata = metadata;
      this.tags = tags;
    }

    public String getUploadId() {
      return uploadId;
    }

    public ReplicationConfig getReplicationConfig() {
      return replicationConfig;
    }

    public Map<String, String> getMetadata() {
      return metadata;
    }

    public Map<String, String> getTags() {
      return tags;
    }
  }

}
