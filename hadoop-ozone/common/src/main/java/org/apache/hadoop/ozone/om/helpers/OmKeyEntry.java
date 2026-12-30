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

package org.apache.hadoop.ozone.om.helpers;

import jakarta.annotation.Nullable;
import java.util.Objects;

/** A key and its optional ETag precondition in a batch delete request. */
public final class OmKeyEntry {
  private final String key;
  private final String expectedETag;

  public OmKeyEntry(String key, @Nullable String expectedETag) {
    this.key = Objects.requireNonNull(key, "key");
    this.expectedETag = expectedETag;
  }

  public String getKey() {
    return key;
  }

  @Nullable
  public String getExpectedETag() {
    return expectedETag;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    OmKeyEntry that = (OmKeyEntry) o;
    return key.equals(that.key) && Objects.equals(expectedETag, that.expectedETag);
  }

  @Override
  public int hashCode() {
    return Objects.hash(key, expectedETag);
  }
}
