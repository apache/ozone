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

package org.apache.hadoop.ozone.om;

import static org.apache.hadoop.hdds.security.exception.OzoneSecurityException.ResultCodes.S3_SECRET_NOT_FOUND;

import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.security.exception.OzoneSecurityException;
import org.apache.hadoop.ozone.om.helpers.S3SecretValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * S3 Secret manager.
 */
public class S3SecretManagerImpl implements S3SecretManager {
  private static final Logger LOG =
      LoggerFactory.getLogger(S3SecretManagerImpl.class);

  private final S3SecretStore s3SecretStore;
  private final S3SecretCache s3SecretCache;
  // The latest transaction whose secret was written to the store, per access ID, until that transaction is flushed.
  private final Map<String, Long> storedIndexes = new ConcurrentHashMap<>();

  /**
   * Constructs S3SecretManager.
   * @param s3SecretStore s3 secret store.
   * @param s3SecretCache s3 secret cache.
   */
  public S3SecretManagerImpl(S3SecretStore s3SecretStore,
                             S3SecretCache s3SecretCache) {
    this.s3SecretStore = s3SecretStore;
    this.s3SecretCache = s3SecretCache;
  }

  @Override
  public S3SecretValue getSecret(String kerberosID) throws IOException {
    Preconditions.checkArgument(StringUtils.isNotBlank(kerberosID),
        "kerberosID cannot be null or empty.");
    S3SecretValue cacheValue = s3SecretCache.get(kerberosID);
    if (cacheValue != null) {
      if (cacheValue.isDeleted()) {
        // The cache entry is marked as deleted which means the user has
        // purposely deleted the secret. Hence, we do not have to check the DB.
        return null;
      }
      return cacheValue;
    }
    S3SecretValue result = s3SecretStore.getSecret(kerberosID);
    if (result != null) {
      updateCache(kerberosID, result);
    }
    return result;
  }

  @Override
  public String getSecretString(String awsAccessKey)
      throws IOException {
    Preconditions.checkArgument(StringUtils.isNotBlank(awsAccessKey),
        "awsAccessKeyId cannot be null or empty.");
    LOG.trace("Get secret for awsAccessKey:{}", awsAccessKey);

    S3SecretValue s3Secret = getSecret(awsAccessKey);
    if (s3Secret == null) {
      throw new OzoneSecurityException("S3 secret not found for " +
          "awsAccessKeyId " + awsAccessKey, S3_SECRET_NOT_FOUND);
    }
    return s3Secret.getAwsSecret();
  }

  @Override
  public void storeSecret(String kerberosId, S3SecretValue secretValue)
      throws IOException {
    // A response flushed after a later transaction has written the store (a re-create stores at apply) must not
    // replace that value. A later value that is not stored yet is stored when it is flushed, so this write is still
    // needed until then, but it must not replace that later value in the cache.
    // Callers hold the S3 secret lock, so the check and the write are atomic.
    final long index = secretValue.getTransactionLogIndex();
    if (isStoredAfter(kerberosId, index)) {
      LOG.debug("Skip storing secret for accessKey:{} at {}: superseded by stored transaction {}",
          kerberosId, index, storedIndexes.get(kerberosId));
      return;
    }
    s3SecretStore.storeSecret(kerberosId, secretValue);
    storedIndexes.merge(kerberosId, index, Math::max);
    final S3SecretValue cached = s3SecretCache == null ? null : s3SecretCache.get(kerberosId);
    if (cached == null || cached.getTransactionLogIndex() <= index) {
      updateCache(kerberosId, secretValue);
    }
    if (LOG.isTraceEnabled()) {
      LOG.trace("Secret for accessKey:{} stored", kerberosId);
    }
  }

  @Override
  public void revokeSecret(String kerberosId) throws IOException {
    s3SecretStore.revokeSecret(kerberosId);
  }

  @Override
  public boolean isStoredAfter(String kerberosId, long transactionLogIndex) {
    final Long stored = storedIndexes.get(kerberosId);
    return stored != null && stored > transactionLogIndex;
  }

  @Override
  public void clearS3Cache(List<Long> flushedTransactionIds) {
    if (!flushedTransactionIds.isEmpty()) {
      // Transactions are flushed in order, so a stored value up to the latest flushed one can no longer be overwritten.
      final long flushed = Collections.max(flushedTransactionIds);
      storedIndexes.values().removeIf(index -> index <= flushed);
    }
    clearCache(flushedTransactionIds);
  }

  @Override
  public <T> T doUnderLock(String lockId, S3SecretFunction<T> action)
      throws IOException {
    throw new UnsupportedOperationException(
        "Lock on locked secret manager is not supported.");
  }

  @Override
  public S3SecretCache cache() {
    return s3SecretCache;
  }

  @Override
  public S3Batcher batcher() {
    return s3SecretStore.batcher();
  }

  @Override
  public void updateCache(String kerberosID, S3SecretValue secret) {
    S3SecretManager.super.updateCache(kerberosID, secret);
  }
}
