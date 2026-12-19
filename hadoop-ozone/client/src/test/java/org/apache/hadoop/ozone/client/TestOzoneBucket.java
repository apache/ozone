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

package org.apache.hadoop.ozone.client;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_LIST_CACHE_SIZE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.client.protocol.ListStatusLightOptions;
import org.apache.hadoop.ozone.om.helpers.BasicOmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OzoneFSUtils;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatusLight;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.mockito.ArgumentCaptor;

/**
 * Unit tests for {@link OzoneBucket}.
 */
public class TestOzoneBucket {

  /** Root entries in key order. With a page size of 3, every page after the first starts at a directory. */
  private static final List<String> ROOT_ENTRIES = Arrays.asList("a/", "b", "c/", "d", "e/", "f", "g/");

  /**
   * getFileStatus(key) must be a full status request (headOp=false), while the
   * headOp overload must forward the flag so the OM can skip the pipeline
   * refresh for type-only checks (HDDS-15678).
   */
  @Test
  public void getFileStatusPropagatesHeadOp() throws IOException {
    ClientProtocol proxy = mock(ClientProtocol.class);
    OzoneBucket bucket = OzoneBucket.newBuilder(new OzoneConfiguration(), proxy)
        .setVolumeName("vol")
        .setName("bucket")
        .build();

    bucket.getFileStatus("key");
    verify(proxy).getOzoneFileStatus("vol", "bucket", "key");

    bucket.getFileStatus("key", true);
    verify(proxy).getOzoneFileStatus("vol", "bucket", "key", true);
  }

  /**
   * The 3-arg convenience method has a default that delegates to the
   * headOp-aware overload with headOp=false, so implementations only need to
   * provide the headOp-aware method and can never silently ignore the flag.
   */
  @Test
  public void clientProtocol3argDefaultDelegates() throws IOException {
    ClientProtocol proxy = mock(ClientProtocol.class, CALLS_REAL_METHODS);
    OzoneFileStatus status = mock(OzoneFileStatus.class);
    doReturn(status).when(proxy)
        .getOzoneFileStatus("vol", "bucket", "key", false);

    assertSame(status, proxy.getOzoneFileStatus("vol", "bucket", "key"));
    verify(proxy).getOzoneFileStatus("vol", "bucket", "key", false);
  }

  @ParameterizedTest
  @NullAndEmptySource
  void shallowRootListingSkipsSeedCall(String prevKey) throws IOException {
    ClientProtocol proxy = listing(ROOT_ENTRIES);

    List<String> names = new ArrayList<>();
    fsoBucket(proxy).listKeys("", prevKey, true).forEachRemaining(key -> names.add(key.getName()));

    assertEquals(ROOT_ENTRIES, names);
    List<ListStatusLightOptions> calls = listStatusLightCalls(proxy, 4);
    assertEquals(Arrays.asList("", "c/", "e/", "g/"),
        calls.stream().map(ListStatusLightOptions::getStartKey).collect(Collectors.toList()));
    assertTrue(calls.stream().noneMatch(ListStatusLightOptions::isAllowPartialPrefixes));
    verifyNoMoreInteractions(proxy);
  }

  @Test
  void shallowRootListingWithMarkerKeepsSeedCall() throws IOException {
    ClientProtocol proxy = listing(ROOT_ENTRIES);

    Iterator<? extends OzoneKey> keys = fsoBucket(proxy).listKeys("", "b", true);

    assertEquals("c/", keys.next().getName());
    List<ListStatusLightOptions> calls = listStatusLightCalls(proxy, 2);
    assertEquals("b", calls.get(0).getStartKey());
    assertTrue(calls.get(0).isAllowPartialPrefixes());
    assertFalse(calls.get(1).isAllowPartialPrefixes());
  }

  @Test
  void shallowListingWithPrefixKeepsSeedCall() throws IOException {
    ClientProtocol proxy = listing(Collections.singletonList("dir/file"));

    fsoBucket(proxy).listKeys("dir/", null, true);

    List<ListStatusLightOptions> calls = listStatusLightCalls(proxy, 2);
    assertTrue(calls.get(0).isAllowPartialPrefixes());
    assertFalse(calls.get(1).isAllowPartialPrefixes());
  }

  /** Mocks listStatusLight over the given sorted entries, returning one page from the start key. */
  private static ClientProtocol listing(List<String> entries) throws IOException {
    ClientProtocol proxy = mock(ClientProtocol.class);
    when(proxy.listStatusLight(any())).thenAnswer(invocation -> {
      ListStatusLightOptions options = invocation.getArgument(0);
      String startKey = OzoneFSUtils.removeTrailingSlashIfNeeded(options.getStartKey());
      return entries.stream()
          .map(name -> keyStatus(OzoneFSUtils.removeTrailingSlashIfNeeded(name), name.endsWith("/")))
          .filter(status -> status.getTrimmedName().compareTo(startKey) >= 0)
          .limit(options.getNumEntries())
          .collect(Collectors.toList());
    });
    return proxy;
  }

  private static List<ListStatusLightOptions> listStatusLightCalls(ClientProtocol proxy, int count)
      throws IOException {
    ArgumentCaptor<ListStatusLightOptions> options = ArgumentCaptor.forClass(ListStatusLightOptions.class);
    verify(proxy, times(count)).listStatusLight(options.capture());
    return options.getAllValues();
  }

  private static OzoneBucket fsoBucket(ClientProtocol proxy) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt(OZONE_CLIENT_LIST_CACHE_SIZE, 3);
    return OzoneBucket.newBuilder(conf, proxy)
        .setVolumeName("vol")
        .setName("bucket")
        .setBucketLayout(BucketLayout.FILE_SYSTEM_OPTIMIZED)
        .build();
  }

  private static OzoneFileStatusLight keyStatus(String name, boolean directory) {
    BasicOmKeyInfo keyInfo = new BasicOmKeyInfo.Builder()
        .setVolumeName("vol")
        .setBucketName("bucket")
        .setKeyName(name)
        .setReplicationConfig(RatisReplicationConfig.getInstance(ReplicationFactor.ONE))
        .setIsFile(!directory)
        .build();
    return new OzoneFileStatusLight(keyInfo, 0, directory);
  }
}
