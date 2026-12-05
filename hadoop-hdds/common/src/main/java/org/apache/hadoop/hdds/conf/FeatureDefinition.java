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

import java.util.Objects;
import org.apache.hadoop.hdds.annotation.InterfaceAudience;

/** The boolean configuration key and default used to select a feature's behavior at service startup. */
@InterfaceAudience.Private
public final class FeatureDefinition {
  private final String key;
  private final boolean enabledByDefault;

  public FeatureDefinition(String key, boolean enabledByDefault) {
    this.key = Objects.requireNonNull(key, "key");
    this.enabledByDefault = enabledByDefault;
  }

  String getKey() {
    return key;
  }

  boolean isEnabledByDefault() {
    return enabledByDefault;
  }
}
