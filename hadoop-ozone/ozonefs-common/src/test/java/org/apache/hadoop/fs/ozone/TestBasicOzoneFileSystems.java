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

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SCM_BLOCK_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SCM_BLOCK_SIZE_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConsts.OM_SNAPSHOT_INDICATOR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.nullable;
import static org.mockito.Mockito.same;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.InvalidPathException;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageSize;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;

/**
 * Unit test for Basic*OzoneFileSystem.
 */
public class TestBasicOzoneFileSystems {
  public static Collection<FileSystem> data() {
    return Arrays.asList(
        new BasicOzoneFileSystem(),
        new BasicRootedOzoneFileSystem()
    );
  }

  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("data")
  public void defaultBlockSize(FileSystem subject) {
    Configuration conf = new OzoneConfiguration();
    subject.setConf(conf);

    long expected = toBytes(OZONE_SCM_BLOCK_SIZE_DEFAULT);
    assertDefaultBlockSize(expected, subject);
  }

  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("data")
  public void defaultBlockSizeCustomized(FileSystem subject) {
    String customValue = "128MB";
    Configuration conf = new OzoneConfiguration();
    conf.set(OZONE_SCM_BLOCK_SIZE, customValue);
    subject.setConf(conf);

    assertDefaultBlockSize(toBytes(customValue), subject);
  }

  // test for filesystem pseduo-posix symlink support
  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("data")
  public void testFileSystemPosixSymlinkSupport(FileSystem subject) {
    if (subject instanceof BasicRootedOzoneFileSystem) {
      assertTrue(subject.supportsSymlinks());
    } else if (subject instanceof BasicOzoneFileSystem) {
      assertFalse(subject.supportsSymlinks());
    } else {
      fail("Test case not implemented for FileSystem: " +
          subject.getClass().getSimpleName());
    }
  }

  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("data")
  public void testCreateSnapshotReturnPath(
      FileSystem subject) throws IOException {
    final String snapshotName = "snap1";

    if (subject instanceof BasicRootedOzoneFileSystem) {
      BasicRootedOzoneClientAdapterImpl adapter =
          mock(BasicRootedOzoneClientAdapterImpl.class);
      doReturn(snapshotName).when(adapter).createSnapshot(any(), any());

      BasicRootedOzoneFileSystem ofs =
          spy((BasicRootedOzoneFileSystem) subject);
      when(ofs.getAdapter()).thenReturn(adapter);

      Path ofsBucketStr = new Path("ofs://om/vol1/buck1/");
      Path ofsDir1 = new Path(ofsBucketStr, "dir1");
      Path res = ofs.createSnapshot(new Path(ofsDir1, snapshotName));

      Path expectedSnapshotRoot = new Path(ofsBucketStr, OM_SNAPSHOT_INDICATOR);
      Path expectedSnapshotPath = new Path(expectedSnapshotRoot, snapshotName);

      // Return value path should be "ofs://om/vol1/buck1/.snapshot/snap1"
      // without the subdirectory "dir1" in the Path.
      assertEquals(expectedSnapshotPath, res);
    } else if (subject instanceof BasicOzoneFileSystem) {
      BasicOzoneClientAdapterImpl adapter =
          mock(BasicOzoneClientAdapterImpl.class);
      doReturn(snapshotName).when(adapter).createSnapshot(any(), any());

      BasicOzoneFileSystem o3fs = spy((BasicOzoneFileSystem) subject);
      when(o3fs.getAdapter()).thenReturn(adapter);

      Path o3fsBucketStr = new Path("o3fs://buck1.vol1.om/");
      Path o3fsDir1 = new Path(o3fsBucketStr, "dir1");
      Path res = o3fs.createSnapshot(new Path(o3fsDir1, snapshotName));

      Path expectedSnapshotRoot =
          new Path(o3fsBucketStr, OM_SNAPSHOT_INDICATOR);
      Path expectedSnapshotPath = new Path(expectedSnapshotRoot, snapshotName);

      // Return value path should be "o3fs://buck1.vol1.om/.snapshot/snap1"
      // without the subdirectory "dir1" in the Path.
      assertEquals(expectedSnapshotPath, res);
    } else {
      fail("Test case not implemented for FileSystem: " +
          subject.getClass().getSimpleName());
    }
  }

  @ParameterizedTest
  @CsvSource(value = {
      // hostname / IPv4 authority (behaviour unchanged)
      "ofs://host:9862/, host, 9862",
      "ofs://omservice1/, omservice1, -1",
      // service id with an underscore: HostAndPort tolerates it (URI.getHost does not)
      "ofs://om_service/, om_service, -1",
      // IPv6 literal authority, with and without a port; the bare literal is
      // passed to the adapter (which re-brackets it), while the filesystem URI
      // keeps the bracketed authority.
      "ofs://[::1]:9862/, ::1, 9862",
      "ofs://[2001:db8::1]/, 2001:db8::1, -1",
  })
  public void testRootedAuthorityParsing(String uri, String expectedHost,
      int expectedPort) throws Exception {
    BasicRootedOzoneFileSystem ofs = spy(new BasicRootedOzoneFileSystem());
    BasicRootedOzoneClientAdapterImpl adapter =
        mock(BasicRootedOzoneClientAdapterImpl.class);
    doReturn(adapter).when(ofs).createAdapter(any(), anyString(), anyInt());

    ofs.initialize(new URI(uri), new OzoneConfiguration());

    ArgumentCaptor<String> hostCaptor = ArgumentCaptor.forClass(String.class);
    ArgumentCaptor<Integer> portCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(ofs).createAdapter(any(), hostCaptor.capture(),
        portCaptor.capture());
    assertEquals(expectedHost, hostCaptor.getValue());
    assertEquals(expectedPort, portCaptor.getValue().intValue());

    // The rebuilt filesystem URI keeps the (bracketed) IPv6 authority intact.
    assertEquals(new URI(uri).getAuthority(), ofs.getUri().getAuthority());
    assertEquals("ofs://" + new URI(uri).getAuthority(), ofs.getUri().toString());
  }

  @Test
  public void testRootedIpv6UriConstructionAndRoundTrip() throws Exception {
    URI uri = new URI("ofs", null, "2001:db8::10", 9862, "/", null, null);
    assertEquals("ofs://[2001:db8::10]:9862/", uri.toString());

    BasicRootedOzoneFileSystem ofs = spy(new BasicRootedOzoneFileSystem());
    BasicRootedOzoneClientAdapterImpl adapter = mock(BasicRootedOzoneClientAdapterImpl.class);
    doReturn(adapter).when(ofs).createAdapter(any(), anyString(), anyInt());
    ofs.initialize(uri, new OzoneConfiguration());

    Path qualified = ofs.makeQualified(new Path("/volume/bucket/key"));
    assertEquals("ofs://[2001:db8::10]:9862/volume/bucket/key", qualified.toString());
    assertEquals(qualified, new Path(qualified.toUri()));
  }

  @ParameterizedTest
  @CsvSource({
      "ofs://2001:db8::10/",
      "ofs://2001:db8::10:9862/"
  })
  public void testRootedAuthorityRejectsUnbracketedIpv6(String uri) throws Exception {
    BasicRootedOzoneFileSystem ofs = new BasicRootedOzoneFileSystem();
    IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
        () -> ofs.initialize(new URI(uri), new OzoneConfiguration()));
    assertTrue(exception.getMessage().contains("must be enclosed in brackets"));
  }

  @Test
  public void testRootedMalformedAuthorityUsesGeneralError() throws Exception {
    BasicRootedOzoneFileSystem ofs = new BasicRootedOzoneFileSystem();
    IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
        () -> ofs.initialize(new URI("ofs://host:123:456/"), new OzoneConfiguration()));
    assertTrue(exception.getMessage().contains("URL should be one of the following formats"));
  }

  @ParameterizedTest
  @CsvSource(value = {
      "o3fs://bucket.volume/, NULL, -1",
      "o3fs://bucket.volume.omservice1/, omservice1, -1",
      "o3fs://bucket.volume.om.example.com:9862/, om.example.com, 9862",
      "o3fs://bucket.volume.192.0.2.1:9862/, 192.0.2.1, 9862"
  }, nullValues = "NULL")
  public void testO3fsAuthorityParsing(String uri, String expectedHost, int expectedPort) throws Exception {
    BasicOzoneFileSystem o3fs = spy(new BasicOzoneFileSystem());
    BasicOzoneClientAdapterImpl adapter = mock(BasicOzoneClientAdapterImpl.class);
    doReturn(adapter).when(o3fs).createAdapter(any(), anyString(), anyString(), nullable(String.class), anyInt());

    o3fs.initialize(new URI(uri), new OzoneConfiguration());

    ArgumentCaptor<String> hostCaptor = ArgumentCaptor.forClass(String.class);
    ArgumentCaptor<Integer> portCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(o3fs).createAdapter(any(), anyString(), anyString(), hostCaptor.capture(), portCaptor.capture());
    assertEquals(expectedHost, hostCaptor.getValue());
    assertEquals(expectedPort, portCaptor.getValue().intValue());
    assertEquals(new URI(uri).getAuthority(), o3fs.getUri().getAuthority());
    assertEquals("o3fs://" + new URI(uri).getAuthority(), o3fs.getUri().toString());
  }

  @Test
  public void testO3fsNullEndpoint() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    BasicOzoneFileSystem o3fs = spy(new BasicOzoneFileSystem());
    BasicOzoneClientAdapterImpl adapter = mock(BasicOzoneClientAdapterImpl.class);
    doReturn(adapter).when(o3fs).createAdapter(any(), anyString(), anyString(), nullable(String.class), anyInt());

    o3fs.initialize(new URI("o3fs://bucket.volume/"), conf);

    verify(o3fs).createAdapter(same(conf), eq("bucket"), eq("volume"), isNull(), eq(-1));
  }

  @Test
  public void testO3fsDottedIpv6UriCannotBeConstructed() {
    assertThrows(URISyntaxException.class,
        () -> new URI("o3fs://bucket.volume.[2001:db8::10]:9862/"));
  }

  @ParameterizedTest
  @CsvSource({
      "o3fs://bucket.volume.2001:db8::10/",
      "o3fs://bucket.volume.2001:db8::10:9862/"
  })
  public void testO3fsInitializationRejectsIpv6LiteralForms(String uri) throws Exception {
    BasicOzoneFileSystem o3fs = new BasicOzoneFileSystem();
    IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
        () -> o3fs.initialize(new URI(uri), new OzoneConfiguration()));
    assertTrue(exception.getMessage().contains("use an OM service ID or DNS name instead"));
  }

  @ParameterizedTest
  @CsvSource({
      "o3fs://[2001:db8::10]/",
      "o3fs://[2001:db8::10]:9862/",
      "o3fs://bucket.volume.host:123:456/"
  })
  public void testO3fsMalformedAuthoritiesUseGeneralError(String uri) throws Exception {
    BasicOzoneFileSystem o3fs = new BasicOzoneFileSystem();
    IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
        () -> o3fs.initialize(new URI(uri), new OzoneConfiguration()));
    assertTrue(exception.getMessage().contains("Ozone file system URL should be one of the following formats"));
  }

  @Test
  public void testRootedAuthorityWithEncodedIllegalCharacter() throws Exception {
    BasicRootedOzoneFileSystem ofs = spy(new BasicRootedOzoneFileSystem());
    doReturn(mock(BasicRootedOzoneClientAdapterImpl.class)).when(ofs).createAdapter(any(), anyString(), anyInt());
    // getAuthority() decodes %20, and the rebuilt URI must reject the space
    IOException e = assertThrows(IOException.class,
        () -> ofs.initialize(new URI("ofs://om%20x/"), new OzoneConfiguration()));
    assertTrue(e.getMessage().startsWith("Invalid Ozone endpoint"));
  }

  @Test
  public void testO3fsAuthorityWithEncodedIllegalCharacter() throws Exception {
    BasicOzoneFileSystem o3fs = spy(new BasicOzoneFileSystem());
    doReturn(mock(BasicOzoneClientAdapterImpl.class))
        .when(o3fs).createAdapter(any(), anyString(), anyString(), nullable(String.class), anyInt());
    IOException e = assertThrows(IOException.class,
        () -> o3fs.initialize(new URI("o3fs://bucket.volume.om%20x/"), new OzoneConfiguration()));
    assertTrue(e.getMessage().startsWith("Invalid Ozone endpoint"));
  }

  @Test
  public void testRootedAuthorityRejectsOutOfRangePort() {
    BasicRootedOzoneFileSystem ofs = spy(new BasicRootedOzoneFileSystem());
    // HostAndPort rejects ports outside 0-65535, unlike a bare Integer.parseInt.
    assertThrows(IllegalArgumentException.class,
        () -> ofs.initialize(new URI("ofs://host:99999/"), new OzoneConfiguration()));
  }

  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("data")
  public void fileBlockLocationsHonorRange(FileSystem subject) throws IOException {
    BlockLocation[] blocks = {
        new BlockLocation(null, null, 0, 100),
        new BlockLocation(null, null, 100, 100),
        new BlockLocation(null, null, 200, 50),
    };
    LocatedFileStatus status = new LocatedFileStatus(new FileStatus(250, false, 3, 100, 0, new Path("/f")), blocks);

    assertThat(subject.getFileBlockLocations(status, 0, 250)).containsExactly(blocks);
    assertThat(subject.getFileBlockLocations(status, 0, Long.MAX_VALUE)).containsExactly(blocks);
    assertThat(subject.getFileBlockLocations(status, 150, Long.MAX_VALUE)).containsExactly(blocks[1], blocks[2]);
    assertThat(subject.getFileBlockLocations(status, 99, 2)).containsExactly(blocks[0], blocks[1]);
    assertThat(subject.getFileBlockLocations(status, 100, 100)).containsExactly(blocks[1]);
    assertThat(subject.getFileBlockLocations(status, 120, 0)).containsExactly(blocks[1]);
    assertThat(subject.getFileBlockLocations(status, 250, 10)).isEmpty();
    assertThrows(IllegalArgumentException.class, () -> subject.getFileBlockLocations(status, -1, 10));
    assertThrows(IllegalArgumentException.class, () -> subject.getFileBlockLocations(status, 0, -1));
  }

  /**
   * The filesystem client rejects paths with ':', and tells how to rename or delete existing ones (HDDS-18118).
   */
  @Test
  public void pathWithColonIsRejectedWithHint() {
    List<Function<Path, String>> pathToKeyFunctions =
        Arrays.asList(new BasicOzoneFileSystem()::pathToKey, new BasicRootedOzoneFileSystem()::pathToKey);
    for (Function<Path, String> pathToKey : pathToKeyFunctions) {
      InvalidPathException e =
          assertThrows(InvalidPathException.class, () -> pathToKey.apply(new Path("/vol/bucket/a:b")));
      assertThat(e.getMessage()).contains("/vol/bucket/a:b", "':' is not supported", "'ozone sh key rename'",
          "'ozone sh key delete'", "'ozone repair om fix-colon-paths'");
      assertEquals("vol/bucket/ab", pathToKey.apply(new Path("/vol/bucket/ab")));
    }
  }

  private void assertDefaultBlockSize(long expected, FileSystem subject) {
    assertEquals(expected, subject.getDefaultBlockSize());

    Path anyPath = new Path("/");
    assertEquals(expected, subject.getDefaultBlockSize(anyPath));

    Path nonExistentFile = new Path("/no/such/file");
    assertEquals(expected, subject.getDefaultBlockSize(nonExistentFile));
  }

  private static long toBytes(String value) {
    StorageSize blockSize = StorageSize.parse(value);
    return (long) blockSize.getUnit().toBytes(blockSize.getValue());
  }

}
