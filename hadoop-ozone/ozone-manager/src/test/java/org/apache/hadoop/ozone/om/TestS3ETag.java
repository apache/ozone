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

package org.apache.hadoop.ozone.om;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfoGroup;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManagerTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LayoutVersion;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/** Tests {@link S3ETag}. */
class TestS3ETag {

  private static final String EMPTY_FILE_ETAG = "d41d8cd98f00b204e9800998ecf8427e";
  private static final S3Authentication S3_AUTH = S3Authentication.newBuilder().setAccessId("user").build();

  @AfterEach
  void clearS3Auth() {
    OzoneManager.setS3Auth(null);
  }

  static Stream<Arguments> keys() {
    return Stream.of(
        arguments("first block of the latest version", key("file", 20, blocks(0, 1, 2), blocks(1, 0x3a, 4)).build(),
            false, "000000000000003a00000000000003a0-oz"),
        arguments("empty file", key("file", 0, blocks(0)).build(), false, EMPTY_FILE_ETAG),
        arguments("empty file with a block", key("file", 0, blocks(0, 1)).build(), false, EMPTY_FILE_ETAG),
        arguments("stored ETag", key("file", 20, blocks(0, 1)).addMetadata(OzoneConsts.ETAG, "stored").build(), false,
            "stored"),
        arguments("stored ETag with the same length and suffix", key("file", 20, blocks(0, 1))
            .addMetadata(OzoneConsts.ETAG, "not-a-computed-etag-but-same-len-oz").build(), false,
            "not-a-computed-etag-but-same-len-oz"),
        arguments("computed ETag of the source of a copy", key("file", 20, blocks(0, 1))
            .addMetadata(OzoneConsts.ETAG, "00000000000000020000000000000020-oz").build(), false,
            "00000000000000010000000000000010-oz"),
        arguments("directory", key("dir", 0, blocks(0)).build(), true, null),
        arguments("directory marker", key("dir/", 0, blocks(0)).build(), false, null),
        arguments("file with a slash at the end", key("file/", 20, blocks(0, 1)).build(), false,
            "00000000000000010000000000000010-oz"),
        arguments("open for hsync", key("file", 20, blocks(0, 1)).addMetadata(OzoneConsts.HSYNC_CLIENT_ID, "1").build(),
            false, null),
        arguments("no blocks", key("file", 20, blocks(0)).build(), false, null));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("keys")
  void computesETag(String name, OmKeyInfo key, boolean isDirectory, String expected) {
    String stored = key.getMetadata().get(OzoneConsts.ETAG);
    OzoneManager.setS3Auth(S3_AUTH);

    OmKeyInfo result = S3ETag.addForRead(key, isDirectory, OMVersionManagerTestUtils.mockFinalizedOmVersionManager());

    assertEquals(expected, result.getMetadata().get(OzoneConsts.ETAG));
    assertEquals(stored, key.getMetadata().get(OzoneConsts.ETAG), "the given key may be shared");
  }

  @Test
  void readsOnlyForS3AfterFinalization() {
    OmKeyInfo key = key("file", 20, blocks(0, 1)).build();
    OMVersionManager finalized = OMVersionManagerTestUtils.mockFinalizedOmVersionManager();

    assertSame(key, S3ETag.addForRead(key, false, finalized));
    OzoneManager.setS3Auth(S3_AUTH);
    assertSame(key, S3ETag.addForRead(key, false, OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager()));
  }

  @ParameterizedTest
  @CsvSource({"true, 0, true", "true, -1, false", "false, 0, false"})
  void writesOnlyForS3AfterFinalizationOnLeader(boolean isS3Request, int versionOffset, boolean added) {
    OmKeyInfo key = key("file", 0, blocks(0)).build();
    OMRequest.Builder request = OMRequest.newBuilder().setCmdType(Type.CreateKey).setClientId("client")
        .setLayoutVersion(LayoutVersion.newBuilder()
            .setVersion(OzoneManagerVersion.S3_COMPUTED_ETAG.serialize() + versionOffset));
    if (isS3Request) {
      request.setS3Authentication(S3_AUTH);
    }

    OmKeyInfo result = S3ETag.addForWrite(key, false, request.build());

    assertEquals(added ? EMPTY_FILE_ETAG : null, result.getMetadata().get(OzoneConsts.ETAG));
  }

  private static OmKeyInfo.Builder key(String name, long size, OmKeyLocationInfoGroup... versions) {
    return new OmKeyInfo.Builder()
        .setVolumeName("volume")
        .setBucketName("bucket")
        .setKeyName(name)
        .setDataSize(size)
        .setReplicationConfig(RatisReplicationConfig.getInstance(ReplicationFactor.THREE))
        .setOmKeyLocationInfos(Arrays.asList(versions));
  }

  /** Blocks with the given container IDs. The local ID is 16 times as large. */
  private static OmKeyLocationInfoGroup blocks(long version, long... containerIDs) {
    List<OmKeyLocationInfo> blocks = Arrays.stream(containerIDs)
        .mapToObj(id -> new OmKeyLocationInfo.Builder()
            .setBlockID(new BlockID(id, 16 * id)).setCreateVersion(version).build())
        .collect(Collectors.toList());
    return new OmKeyLocationInfoGroup(version, blocks);
  }
}
