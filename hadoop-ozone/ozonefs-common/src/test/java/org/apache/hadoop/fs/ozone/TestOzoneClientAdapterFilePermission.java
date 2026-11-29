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

package org.apache.hadoop.fs.ozone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.client.protocol.ListStatusLightOptions;
import org.apache.hadoop.ozone.om.helpers.ListStatusResult;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatusLight;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests that ofs and o3fs report the configured file permission for files and 777 for directories, in both full and
 * lite listings. Uses partial mocks so no OM connection is required.
 */
public class TestOzoneClientAdapterFilePermission {

  private static final short FILE_PERMISSION = 0600;
  private static final Path WORKING_DIR = new Path("/");

  private static OzoneFileStatus status(String keyName, boolean isDir) {
    OmKeyInfo keyInfo = new OmKeyInfo.Builder()
        .setVolumeName("vol")
        .setBucketName("bucket")
        .setKeyName(keyName)
        .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE))
        .setOmKeyLocationInfos(Collections.emptyList())
        .setDataSize(0)
        .setCreationTime(0)
        .setModificationTime(0)
        .setAcls(Collections.emptyList())
        .build();
    return new OzoneFileStatus(keyInfo, 512, isDir);
  }

  private static List<OzoneFileStatus> statuses() {
    return Arrays.asList(status("dir/file", false), status("dir/sub", true));
  }

  private static List<OzoneFileStatusLight> lightStatuses() {
    return statuses().stream().map(OzoneFileStatusLight::fromOzoneFileStatus).collect(Collectors.toList());
  }

  private static void assertPermissions(List<FileStatusAdapter> result) {
    assertEquals(2, result.size());
    assertFalse(result.get(0).isDir());
    assertEquals(FILE_PERMISSION, result.get(0).getPermission());
    assertTrue(result.get(1).isDir());
    assertEquals((short) 0777, result.get(1).getPermission());
  }

  private static void setField(Class<?> type, Object target, String name, Object value) throws Exception {
    Field field = type.getDeclaredField(name);
    field.setAccessible(true);
    field.set(target, value);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void ofsReportsConfiguredFilePermission(boolean lite) throws Exception {
    BasicRootedOzoneClientAdapterImpl adapter = mock(BasicRootedOzoneClientAdapterImpl.class, CALLS_REAL_METHODS);
    ClientProtocol proxy = mock(ClientProtocol.class);
    when(proxy.getOmVersion()).thenReturn(OzoneManagerVersion.LIST_STATUS_REJECTS_OBS);
    when(proxy.listStatusPage(any(ListStatusLightOptions.class)))
        .thenReturn(ListStatusResult.of(statuses(), false));
    when(proxy.listStatusLightPage(any(ListStatusLightOptions.class)))
        .thenReturn(ListStatusResult.of(lightStatuses(), false));
    setField(BasicRootedOzoneClientAdapterImpl.class, adapter, "proxy", proxy);
    setField(BasicRootedOzoneClientAdapterImpl.class, adapter, "config", new OzoneConfiguration());
    setField(BasicRootedOzoneClientAdapterImpl.class, adapter, "filePermission", FILE_PERMISSION);

    assertPermissions(adapter.listStatus("/vol/bucket/dir", false, "", 100, URI.create("ofs://om/"), WORKING_DIR,
        "user", lite));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void o3fsReportsConfiguredFilePermission(boolean lite) throws Exception {
    BasicOzoneClientAdapterImpl adapter = mock(BasicOzoneClientAdapterImpl.class, CALLS_REAL_METHODS);
    OzoneBucket bucket = mock(OzoneBucket.class);
    when(bucket.listStatusPage(anyString(), anyBoolean(), anyString(), anyLong()))
        .thenReturn(ListStatusResult.of(statuses(), false));
    when(bucket.listStatusLightPage(anyString(), anyBoolean(), anyString(), anyLong()))
        .thenReturn(ListStatusResult.of(lightStatuses(), false));
    setField(BasicOzoneClientAdapterImpl.class, adapter, "bucket", bucket);
    setField(BasicOzoneClientAdapterImpl.class, adapter, "filePermission", FILE_PERMISSION);

    assertPermissions(adapter.listStatus("dir", false, "", 100, URI.create("o3fs://bucket.vol/"), WORKING_DIR,
        "user", lite));
  }
}
