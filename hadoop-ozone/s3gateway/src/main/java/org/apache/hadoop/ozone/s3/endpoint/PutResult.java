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

import java.util.Optional;
import org.apache.hadoop.ozone.om.helpers.LifecycleExpirationInfo;

/**
 * Result of a put operation.
 */
public class PutResult {
  private final String md5Hash;
  private final long size;
  private final Optional<LifecycleExpirationInfo> lifecycleExpiration;

  public PutResult(String md5Hash, long size, Optional<LifecycleExpirationInfo> lifecycleExpiration) {
    this.md5Hash = md5Hash;
    this.size = size;
    this.lifecycleExpiration = lifecycleExpiration;
  }

  public String getMd5Hash() {
    return md5Hash;
  }

  public long getSize() {
    return size;
  }

  /**
   * @return when the key expires under the bucket lifecycle configuration, empty if no enabled Expiration rule
   *     applies to the key or it is not known
   */
  public Optional<LifecycleExpirationInfo> getLifecycleExpiration() {
    return lifecycleExpiration;
  }
}
