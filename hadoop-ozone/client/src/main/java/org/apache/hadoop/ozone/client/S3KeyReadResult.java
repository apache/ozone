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

import java.util.Objects;
import java.util.Optional;
import org.apache.hadoop.ozone.om.helpers.LifecycleExpirationInfo;

/**
 * Key metadata and the S3-only details returned with it by a single S3 {@code GetKeyInfo} call, for HeadObject and
 * GetObject.
 *
 * @param <K> {@link OzoneKey} for HeadObject, {@link OzoneKeyDetails} for GetObject
 */
public final class S3KeyReadResult<K extends OzoneKey> {

  private final K key;
  private final Optional<LifecycleExpirationInfo> lifecycleExpiration;
  private final Optional<Integer> completedPartsCount;

  public S3KeyReadResult(K key, LifecycleExpirationInfo lifecycleExpiration) {
    this(key, lifecycleExpiration, null);
  }

  public S3KeyReadResult(K key, LifecycleExpirationInfo lifecycleExpiration, Integer completedPartsCount) {
    this.key = Objects.requireNonNull(key, "key == null");
    this.lifecycleExpiration = Optional.ofNullable(lifecycleExpiration);
    this.completedPartsCount = Optional.ofNullable(completedPartsCount);
  }

  public Optional<Integer> getCompletedPartsCount() {
    return completedPartsCount;
  }

  public K getKey() {
    return key;
  }

  /**
   * Returns when the key expires under the bucket lifecycle configuration, empty if no enabled Expiration rule applies
   * to the key or it is not known.
   */
  public Optional<LifecycleExpirationInfo> getLifecycleExpiration() {
    return lifecycleExpiration;
  }
}
