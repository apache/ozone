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

package org.apache.hadoop.hdds.scm.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link NetUtils}.
 */
public class TestNetUtils {

  @Test
  public void testNormalize() {
    assertEquals("", NetUtils.normalize(null));
    assertEquals("", NetUtils.normalize(""));
    assertEquals("/", NetUtils.normalize("/"));
    assertThrows(IllegalArgumentException.class, () -> NetUtils.normalize("x"));
    assertEquals("/a/b/c", NetUtils.normalize("/a/b/c"));
    assertEquals("/a/b/c/$", NetUtils.normalize("/a/b/c/$"));

    // multiple trailing '/'
    assertEquals("/a/b", NetUtils.normalize("/a/b//"));
    assertEquals("/", NetUtils.normalize("//"));
    assertEquals("/", NetUtils.normalize("///"));
  }

  @Test
  public void testLocationToDepth() {
    assertLocationToDepth(null);
    assertLocationToDepth("");
    assertLocationToDepth("/");
    assertLocationToDepth("//");
    assertLocationToDepth("/a");
    assertLocationToDepth("/a/");
    assertLocationToDepth("/a/b/");
    assertLocationToDepth("/a/b//");
    assertLocationToDepth("/a//b");
    assertLocationToDepth("/a/b/c/$");
    assertLocationToDepth("/dc1/rack1/ng1/node1");

    assertThrowsLocationToDepth("x");
    assertThrowsLocationToDepth("x/y");

    // oldLocationToDepth will return 0 which is incorrect
    assertEquals(0, oldLocationToDepth("///"));
    assertEquals(1, NetUtils.locationToDepth("///"));
  }

  static void assertLocationToDepth(String location) {
    assertEquals(oldLocationToDepth(location), NetUtils.locationToDepth(location));
  }

  static void assertThrowsLocationToDepth(String location) {
    assertThrows(IllegalArgumentException.class, () -> oldLocationToDepth(location));
    assertThrows(IllegalArgumentException.class, () -> NetUtils.locationToDepth(location));
  }

  static int oldLocationToDepth(String location) {
    String newLocation = oldNormalize(location);
    return newLocation.equals(NetConstants.PATH_SEPARATOR_STR) ? 1 :
        newLocation.split(NetConstants.PATH_SEPARATOR_STR).length;
  }

  static String oldNormalize(String path) {
    if (path == null) {
      return NetConstants.ROOT;
    }

    int len = path.length();
    if (len == 0) {
      return NetConstants.ROOT;
    }

    if (path.charAt(0) != NetConstants.PATH_SEPARATOR) {
      throw new IllegalArgumentException(
          "Network Location path does not start with "
              + NetConstants.PATH_SEPARATOR_STR + ": " + path);
    }

    // Remove any trailing NetConstants.PATH_SEPARATOR
    return len == 1 ? path : StringUtils.removeEnd(path,
        NetConstants.PATH_SEPARATOR_STR);
  }
}
