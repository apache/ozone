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

package org.apache.hadoop.hdds.conf;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_STORAGE_POLICY_ENABLED;
import static org.apache.hadoop.ozone.OzoneConfigKeys.STORAGE_POLICY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.function.IntSupplier;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** Verifies startup selection independently of the owning services. */
class TestFeatureSelector {
  private static final String REPORT_TOTALS_KEY = "test.recon.report.totals";
  private static final FeatureDefinition REPORT_TOTALS = new FeatureDefinition(REPORT_TOTALS_KEY, true);

  @Test
  void serviceInstancesKeepIndependentSettingsForDifferentFeatures() {
    OzoneConfiguration conf = new OzoneConfiguration();
    FeatureSelector first = new FeatureSelector(conf, STORAGE_POLICY, REPORT_TOTALS);
    conf.setBoolean(OZONE_STORAGE_POLICY_ENABLED, true);
    conf.setBoolean(REPORT_TOTALS_KEY, false);
    FeatureSelector second = new FeatureSelector(conf, STORAGE_POLICY, REPORT_TOTALS);

    Supplier<String> ordinary = first.select(STORAGE_POLICY, () -> () -> "ordinary", () -> fail("typed factory"));
    IntSupplier withTotal = first.select(REPORT_TOTALS, () -> fail("detail-only factory"), () -> () -> 3);
    Supplier<String> typed = second.select(STORAGE_POLICY, () -> fail("ordinary factory"), () -> () -> "typed");
    IntSupplier details = second.select(REPORT_TOTALS, () -> () -> 2, () -> fail("totals factory"));

    assertEquals("ordinary", ordinary.get());
    assertEquals(3, withTotal.getAsInt());
    assertEquals("typed", typed.get());
    assertEquals(2, details.getAsInt());
  }

  @Test
  void explicitlyDisabledFeaturePropagatesFactoryFailure() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_STORAGE_POLICY_ENABLED, false);
    FeatureSelector selector = new FeatureSelector(conf, STORAGE_POLICY);
    IllegalStateException failure = new IllegalStateException("could not initialize");
    assertSame(failure, assertThrows(IllegalStateException.class, () -> selector.select(STORAGE_POLICY, () -> {
      throw failure;
    }, () -> fail("typed factory"))));
  }

  @Test
  void rejectsUnknownAndDuplicateKeys() {
    OzoneConfiguration conf = new OzoneConfiguration();
    FeatureSelector selector = new FeatureSelector(conf, STORAGE_POLICY);
    assertThrows(IllegalArgumentException.class, () -> selector.select(REPORT_TOTALS,
        () -> fail("unexpected OFF factory"), () -> fail("unexpected ON factory")));
    assertThrows(IllegalArgumentException.class, () -> new FeatureSelector(conf, STORAGE_POLICY,
        new FeatureDefinition(OZONE_STORAGE_POLICY_ENABLED, true)));
  }
}
