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

package org.apache.hadoop.ozone.om.response.s3.objectlock;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.response.key.OMKeyResponseTests;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.PutObjectLegalHoldResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.junit.jupiter.api.Test;

/**
 * Test put object legal hold response.
 */
public class TestS3PutObjectLegalHoldResponse extends OMKeyResponseTests {

  @Test
  public void testAddToDBBatch() throws Exception {
    OMResponse omResponse = OMResponse.newBuilder()
        .setPutObjectLegalHoldResponse(PutObjectLegalHoldResponse.getDefaultInstance())
        .setStatus(Status.OK)
        .setCmdType(Type.PutObjectLegalHold)
        .build();

    OMRequestTestUtils.addKeyToTable(false, false, volumeName, bucketName, keyName, clientID,
        RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE), omMetadataManager);
    String ozoneKey = omMetadataManager.getOzoneKey(volumeName, bucketName, keyName);
    OmKeyInfo omKeyInfo = omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey);
    assertFalse(omKeyInfo.getLegalHold());

    omKeyInfo = omKeyInfo.toBuilder().setLegalHold(true).build();
    new S3PutObjectLegalHoldResponse(omResponse, omKeyInfo).addToDBBatch(omMetadataManager, batchOperation);

    // Do manual commit and see whether addToBatch is successful or not.
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    assertTrue(omMetadataManager.getKeyTable(getBucketLayout()).get(ozoneKey).getLegalHold());
  }
}
