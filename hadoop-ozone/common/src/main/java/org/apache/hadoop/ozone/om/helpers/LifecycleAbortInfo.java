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

import java.time.Instant;
import java.util.Objects;
import net.jcip.annotations.Immutable;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;

/**
 * When a multipart upload becomes eligible for abort under the bucket lifecycle configuration, and which rule aborts
 * it.
 */
@Immutable
public final class LifecycleAbortInfo {
  private final Instant abortTime;
  private final String ruleId;

  public LifecycleAbortInfo(Instant abortTime, String ruleId) {
    this.abortTime = Objects.requireNonNull(abortTime, "abortTime == null");
    this.ruleId = Objects.requireNonNull(ruleId, "ruleId == null");
  }

  public Instant getAbortTime() {
    return abortTime;
  }

  public String getRuleId() {
    return ruleId;
  }

  public OzoneManagerProtocolProtos.LifecycleAbortInfo getProtobuf() {
    return OzoneManagerProtocolProtos.LifecycleAbortInfo.newBuilder()
        .setAbortTime(abortTime.toEpochMilli())
        .setRuleId(ruleId)
        .build();
  }

  public static LifecycleAbortInfo getFromProtobuf(OzoneManagerProtocolProtos.LifecycleAbortInfo abortInfo) {
    return new LifecycleAbortInfo(Instant.ofEpochMilli(abortInfo.getAbortTime()), abortInfo.getRuleId());
  }

  @Override
  public String toString() {
    return "LifecycleAbortInfo{" +
        "abortTime=" + abortTime +
        ", ruleId='" + ruleId + '\'' +
        '}';
  }
}
