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

package org.apache.hadoop.ozone.client.protocol;

import jakarta.annotation.Nullable;

/**
 * Options for {@link ClientProtocol#renameObject}: the conditions that OM checks as part of the rename. Each one
 * is optional, and the rename fails unless all that are set hold.
 */
public final class RenameObjectOptions {

  private final String expectedSourceETag;
  private final Long expectedSourceGeneration;
  private final Long expectedDestinationGeneration;

  private RenameObjectOptions(Builder b) {
    this.expectedSourceETag = b.expectedSourceETag;
    this.expectedSourceGeneration = b.expectedSourceGeneration;
    this.expectedDestinationGeneration = b.expectedDestinationGeneration;
  }

  /** @return the ETag the source must have, or null. */
  @Nullable
  public String getExpectedSourceETag() {
    return expectedSourceETag;
  }

  /** @return the generation the source must have, or null. */
  @Nullable
  public Long getExpectedSourceGeneration() {
    return expectedSourceGeneration;
  }

  /**
   * @return the generation the destination must have, where {@code OzoneConsts.EXPECTED_GEN_CREATE_IF_ABSENT}
   *     requires that the destination does not exist, or null.
   */
  @Nullable
  public Long getExpectedDestinationGeneration() {
    return expectedDestinationGeneration;
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  /** Builder for {@link RenameObjectOptions}. */
  public static final class Builder {
    private String expectedSourceETag;
    private Long expectedSourceGeneration;
    private Long expectedDestinationGeneration;

    private Builder() {
    }

    public Builder setExpectedSourceETag(@Nullable String eTag) {
      this.expectedSourceETag = eTag;
      return this;
    }

    public Builder setExpectedSourceGeneration(@Nullable Long generation) {
      validateNonNegativeGeneration("expectedSourceGeneration", generation);
      this.expectedSourceGeneration = generation;
      return this;
    }

    public Builder setExpectedDestinationGeneration(@Nullable Long generation) {
      validateNonNegativeGeneration("expectedDestinationGeneration", generation);
      this.expectedDestinationGeneration = generation;
      return this;
    }

    private static void validateNonNegativeGeneration(String name, @Nullable Long generation) {
      if (generation != null && generation < 0) {
        throw new IllegalArgumentException(name + " must be non-negative, got: " + generation);
      }
    }

    public RenameObjectOptions build() {
      return new RenameObjectOptions(this);
    }
  }
}
