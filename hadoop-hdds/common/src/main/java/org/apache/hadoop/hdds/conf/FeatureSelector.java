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

package org.apache.hadoop.hdds.conf;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import org.apache.hadoop.hdds.annotation.InterfaceAudience;

/**
 * Captures a service instance's feature settings at startup. The service uses this snapshot to
 * construct the implementations its handlers will use.
 */
@InterfaceAudience.Private
public final class FeatureSelector {
  private final Map<String, Boolean> enabledByKey;

  /** Reads each supplied feature's configuration. Each key must appear only once. */
  public FeatureSelector(ConfigurationSource conf, FeatureDefinition... features) {
    ImmutableMap.Builder<String, Boolean> settings = ImmutableMap.builder();
    for (FeatureDefinition feature : features) {
      String key = feature.getKey();
      settings.put(key, conf.getBoolean(key, feature.isEnabledByDefault()));
    }
    enabledByKey = settings.build();
  }

  /**
   * Invokes only the factory selected for the feature's key. Each call constructs its own result
   * and propagates any exception from the selected factory.
   * @throws IllegalArgumentException if the key was not supplied at construction
   */
  public <T> T select(FeatureDefinition feature, Supplier<? extends T> whenOff, Supplier<? extends T> whenOn) {
    Boolean enabled = enabledByKey.get(feature.getKey());
    if (enabled == null) {
      throw new IllegalArgumentException("Feature was not configured for this selector: " + feature.getKey());
    }
    return Objects.requireNonNull((enabled ? whenOn : whenOff).get(), feature.getKey());
  }
}
