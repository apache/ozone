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

package org.apache.hadoop.ozone.om.response.key;

import java.io.IOException;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;

/** Persists the existing key with its updated retention metadata. */
public final class OMKeySetRetentionResponse extends OmKeyResponse {
  private final OmKeyInfo keyInfo;

  public OMKeySetRetentionResponse(OMResponse response, OmKeyInfo keyInfo, BucketLayout layout) {
    super(response, layout);
    this.keyInfo = keyInfo;
  }

  public OMKeySetRetentionResponse(OMResponse response, BucketLayout layout) {
    this(response, null, layout);
    checkStatusNotOK();
  }

  @Override
  protected void addToDBBatch(OMMetadataManager metadata, BatchOperation batch) throws IOException {
    String dbKey = metadata.getOzoneKey(keyInfo.getVolumeName(), keyInfo.getBucketName(), keyInfo.getKeyName());
    metadata.getKeyTable(getBucketLayout()).putWithBatch(batch, dbKey, keyInfo);
  }
}
