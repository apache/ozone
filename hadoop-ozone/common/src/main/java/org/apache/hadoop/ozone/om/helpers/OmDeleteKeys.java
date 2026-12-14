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

import java.util.Collections;
import java.util.List;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyToDelete;

/**
 * Represent class which has info of Keys to be deleted from Client.
 */
public class OmDeleteKeys {

  private String volume;
  private String bucket;

  private List<String> keyNames;
  private final List<KeyToDelete> conditionalKeys;

  public OmDeleteKeys(String volume, String bucket, List<String> keyNames) {
    this(volume, bucket, keyNames, Collections.emptyList());
  }

  public OmDeleteKeys(String volume, String bucket, List<String> keyNames, List<KeyToDelete> conditionalKeys) {
    this.volume = volume;
    this.bucket = bucket;
    this.keyNames = keyNames;
    this.conditionalKeys = conditionalKeys;
  }

  public String getVolume() {
    return volume;
  }

  public String getBucket() {
    return bucket;
  }

  public List< String > getKeyNames() {
    return keyNames;
  }

  public List<KeyToDelete> getConditionalKeys() {
    return conditionalKeys;
  }
}
