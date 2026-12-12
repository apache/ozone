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

package org.apache.hadoop.ozone.debug;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Tests {@link ColonPathFinder}.
 */
class TestColonPathFinder {

  @Test
  void colonPaths() {
    assertThat(ColonPathFinder.colonPaths("a/b")).isEmpty();
    assertThat(ColonPathFinder.colonPaths("a:b")).containsExactly("a:b");
    assertThat(ColonPathFinder.colonPaths("a:b/")).containsExactly("a:b/");
    assertThat(ColonPathFinder.colonPaths("x/a:b/c/d:e")).containsExactly("x/a:b/", "x/a:b/c/d:e");
    assertThat(ColonPathFinder.colonPaths("x/a:b/c:d/")).containsExactly("x/a:b/", "x/a:b/c:d/");
  }
}
