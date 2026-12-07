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

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.junit.jupiter.api.Test;

/**
 * Tests the generators that propose a versionId, and the configuration that
 * selects one.
 */
public class TestVersionIdGenerator {

  /**
   * The contract a generator owes: ids above the reserved unset value. They
   * need not increase, since the UniqueId counter wraps regardless of the
   * millisecond; a key's versions are ordered by the allocator's floor.
   */
  @Test
  void proposedIdsAreAboveTheUnsetValue() {
    final VersionIdGenerator generator = new UniqueIdVersionIdGenerator();

    for (int i = 0; i < 200000; i++) {
      final long versionId = generator.generateVersionId();
      assertTrue(versionId > VersionIdGenerator.UNSET_VERSION_ID,
          "proposed " + versionId);
    }
  }

  @Test
  void theProposedIdReadsAsTheTimeOfTheWrite() {
    final long before = System.currentTimeMillis();
    final long versionId = new UniqueIdVersionIdGenerator().generateVersionId();
    final long after = System.currentTimeMillis();

    final long millis = versionId >> Short.SIZE;
    assertTrue(millis >= before && millis <= after,
        "versionId " + versionId + " does not read as a millisecond between "
            + before + " and " + after);
  }

  @Test
  void timeBasedIdsAreTheClusterDefault() {
    assertInstanceOf(UniqueIdVersionIdGenerator.class,
        VersionIdGenerator.fromConfiguration(new OzoneConfiguration()));
  }

  @Test
  void theGeneratorIsSelectedByClassName() {
    assertInstanceOf(FixedVersionIdGenerator.class,
        VersionIdGenerator.fromConfiguration(
            configuredWith(FixedVersionIdGenerator.class.getName())));
  }

  @Test
  void anUnknownGeneratorClassIsRejected() {
    assertThrows(RuntimeException.class,
        () -> VersionIdGenerator.fromConfiguration(
            configuredWith("org.apache.hadoop.ozone.om.helpers.NoSuchThing")));
  }

  @Test
  void aClassThatIsNotAGeneratorIsRejected() {
    assertThrows(RuntimeException.class,
        () -> VersionIdGenerator.fromConfiguration(
            configuredWith(String.class.getName())));
  }

  private static OzoneConfiguration configuredWith(String generatorClass) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OMConfigKeys.OZONE_OM_VERSIONING_VERSION_ID_GENERATOR,
        generatorClass);
    return conf;
  }

  /** A generator that exists only to be named in configuration. */
  public static class FixedVersionIdGenerator implements VersionIdGenerator {
    @Override
    public long generateVersionId() {
      return 1L;
    }
  }
}
