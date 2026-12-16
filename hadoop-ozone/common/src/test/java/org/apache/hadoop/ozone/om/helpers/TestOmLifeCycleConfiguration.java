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

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;
import static org.apache.hadoop.ozone.om.helpers.OMLCUtils.assertOMException;
import static org.apache.hadoop.ozone.om.helpers.OMLCUtils.getFutureDateString;
import static org.apache.hadoop.ozone.om.helpers.OMLCUtils.getOmLCAndOperatorBuilder;
import static org.apache.hadoop.ozone.om.helpers.OMLCUtils.getOmLCFilterBuilder;
import static org.apache.hadoop.ozone.om.helpers.OMLCUtils.getOmLCRuleBuilder;
import static org.apache.hadoop.ozone.om.helpers.OMLCUtils.getOmLifecycleConfiguration;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.google.common.collect.ImmutableMap;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.OmLCFilter.Tag;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Test lifecycle configuration related entities.
 */
public class TestOmLifeCycleConfiguration {

  private static final long MPU_CREATION_TIME = Instant.parse("2026-11-26T01:26:16Z").toEpochMilli();

  @Test
  public void testCreateValidLCConfiguration() throws OMException {
    OmLifecycleConfiguration lcc = new OmLifecycleConfiguration.Builder()
        .setVolume("s3v")
        .setBucket("spark")
        .setRules(Collections.singletonList(new OmLCRule.Builder()
            .setId("spark logs")
                .setPrefix("")
            .setAction(new OmLCExpiration.Builder()
                .setDays(30)
                .build())
            .build()))
        .build();

    assertDoesNotThrow(lcc::valid);
  }

  @Test
  public void testCreateInValidLCConfiguration() throws OMException {
    OmLCRule rule = new OmLCRule.Builder()
        .setId("spark logs")
        .setPrefix("")
        .setAction(new OmLCExpiration.Builder().setDays(30).build())
        .build();

    List<OmLCRule> rules = Collections.singletonList(rule);

    OmLifecycleConfiguration.Builder lcc0 = getOmLifecycleConfiguration(null, "bucket", rules);
    assertOMException(lcc0::build, INVALID_REQUEST, "Volume cannot be blank");

    OmLifecycleConfiguration.Builder lcc1 = getOmLifecycleConfiguration("volume", null, rules);
    assertOMException(lcc1::build, INVALID_REQUEST, "Bucket cannot be blank");

    OmLifecycleConfiguration.Builder lcc3 = getOmLifecycleConfiguration(
        "volume", "bucket", Collections.emptyList());
    assertOMException(lcc3::build, INVALID_REQUEST,
        "At least one rules needs to be specified in a lifecycle configuration");

    List<OmLCRule> rules4 = new ArrayList<>(
        OmLifecycleConfiguration.LC_MAX_RULES + 1);
    for (int i = 0; i < OmLifecycleConfiguration.LC_MAX_RULES + 1; i++) {
      OmLCRule r = new OmLCRule.Builder()
          .setId(Integer.toString(i))
          .setAction(new OmLCExpiration.Builder().setDays(30).build())
          .setPrefix("")
          .build();
      rules4.add(r);
    }
    OmLifecycleConfiguration.Builder lcc4 = getOmLifecycleConfiguration("volume", "bucket", rules4);
    assertOMException(lcc4::build, INVALID_REQUEST,
        "The number of lifecycle rules must not exceed the allowed limit of");
  }

  @Test
  public void testToBuilder() throws OMException {
    String volume = "test-volume";
    String bucket = "test-bucket";
    long creationTime = System.currentTimeMillis();
    long objectID = 123456L;
    long updateID = 78910L;

    OmLCRule rule1 = new OmLCRule.Builder()
        .setId("test-rule1")
        .setAction(new OmLCExpiration.Builder().setDays(30).build())
        .setPrefix("")
        .build();

    OmLCRule rule2 = new OmLCRule.Builder()
        .setId("test-rule2")
        .setPrefix("")
        .setAction(new OmLCExpiration.Builder().setDays(60).build())
        .build();

    OmLifecycleConfiguration originalConfig = new OmLifecycleConfiguration.Builder()
        .setVolume(volume)
        .setBucket(bucket)
        .setCreationTime(creationTime)
        .addRule(rule1)
        .addRule(rule2)
        .setObjectID(objectID)
        .setUpdateID(updateID)
        .build();

    OmLifecycleConfiguration.Builder builder = originalConfig.toBuilder();
    OmLifecycleConfiguration rebuiltConfig = builder.build();

    assertEquals(volume, rebuiltConfig.getVolume());
    assertEquals(bucket, rebuiltConfig.getBucket());
    assertEquals(creationTime, rebuiltConfig.getCreationTime());
    assertEquals(2, rebuiltConfig.getRules().size());
    assertEquals(rule1.getId(), rebuiltConfig.getRules().get(0).getId());
    assertEquals(rule2.getId(), rebuiltConfig.getRules().get(1).getId());
    assertEquals(objectID, rebuiltConfig.getObjectID());
    assertEquals(updateID, rebuiltConfig.getUpdateID());
  }

  @Test
  public void testComplexLifecycleConfiguration() throws OMException {
    List<OmLCRule> rules = new ArrayList<>();

    // Rule 1: Simple expiration by days with prefix
    rules.add(new OmLCRule.Builder()
        .setId("rule1")
        .setEnabled(true)
        .setPrefix("/logs/")
        .setAction(new OmLCExpiration.Builder().setDays(30).build())
        .build());

    // Rule 2: Expiration by date with tag filter
    rules.add(new OmLCRule.Builder()
        .setId("rule2")
        .setEnabled(true)
        .setFilter(getOmLCFilterBuilder(null, new Tag("temporary", "true"), null).build())
        .setAction(new OmLCExpiration.Builder()
            .setDate(getFutureDateString(100))
            .build())
        .build());

    // Rule 3: Expiration with complex AND filter
    rules.add(new OmLCRule.Builder()
        .setId("rule3")
        .setEnabled(true)
        .setFilter(getOmLCFilterBuilder(null, null,
            getOmLCAndOperatorBuilder("/backups/",
                ImmutableMap.of("tier", "archive", "retention", "short"))
                .build())
            .build())
        .setAction(new OmLCExpiration.Builder().setDays(365).build())
        .build());

    OmLifecycleConfiguration config = new OmLifecycleConfiguration.Builder()
        .setVolume("test-volume")
        .setBucket("test-bucket")
        .setRules(rules)
        .build();

    assertDoesNotThrow(config::valid);
    assertEquals(3, config.getRules().size());
  }

  @Test
  public void testDisabledRule() throws OMException {
    OmLCRule rule = new OmLCRule.Builder()
        .setId("disabled-rule")
        .setEnabled(false) // Explicitly disabled
        .setPrefix("/temp/")
        .setAction(new OmLCExpiration.Builder().setDays(7).build())
        .build();

    assertFalse(rule.isEnabled());
    assertDoesNotThrow(() -> rule.valid(BucketLayout.DEFAULT, System.currentTimeMillis()));
  }

  @Test
  public void testProtobufConversion() throws OMException {
    // Object to proto
    OmLCRule rule = getOmLCRuleBuilder("test-rule", "/logs/", true,  30, null).build();
    List<OmLCRule> rules = Collections.singletonList(rule);
    OmLifecycleConfiguration.Builder builder = getOmLifecycleConfiguration("test-volume", "test-bucket", rules);
    OmLifecycleConfiguration config = builder.setCreationTime(System.currentTimeMillis())
        .setRules(rules)
        .setObjectID(123456L)
        .setUpdateID(78910L)
        .build();
    LifecycleConfiguration proto = config.getProtobuf();

    // Proto to Object
    OmLifecycleConfiguration configFromProto =
        OmLifecycleConfiguration.getFromProtobuf(proto);
    assertEquals("test-volume", configFromProto.getVolume());
    assertEquals("test-bucket", configFromProto.getBucket());
    assertEquals(config.getCreationTime(), configFromProto.getCreationTime());
    assertEquals(config.getObjectID(), configFromProto.getObjectID());
    assertEquals(config.getUpdateID(), configFromProto.getUpdateID());
    assertNotNull(configFromProto.getRules());
    assertEquals(1, configFromProto.getRules().size());
    OmLCRule ruleFromProto = configFromProto.getRules().get(0);
    assertEquals(config.getRules().get(0).getId(), ruleFromProto.getId());
    assertEquals(config.getRules().get(0).getEffectivePrefix(), ruleFromProto.getEffectivePrefix());
    assertEquals(30, ruleFromProto.getExpiration().getDays());
  }

  @Test
  public void testOMStartupWithPastExpirationDate() throws OMException {
    // Simulate a lifecycle configuration with expiration date in the past
    // This scenario can happen when OM restarts after some time has passed
    // since the lifecycle configuration was created.
    
    // Create a rule with expiration date that is in the past (simulating old config)
    String pastDate = getFutureDateString(-1); // A date clearly in the past (1 day ago)
    OmLCExpiration pastExpiration = new OmLCExpiration.Builder()
        .setDate(pastDate)
        .build();
    
    OmLCRule ruleWithPastDate = new OmLCRule.Builder()
        .setId("test-rule-past-date")
        .setPrefix("/old-logs/")
        .setEnabled(true)
        .addAction(pastExpiration)
        .build();
    
    OmLifecycleConfiguration config = new OmLifecycleConfiguration.Builder()
        .setVolume("test-volume")
        .setBucket("test-bucket")
        .setBucketLayout(BucketLayout.DEFAULT)
        // An Expiration was created two days ago and expired 1 day ago, should be valid
        .setCreationTime(ZonedDateTime.now(ZoneOffset.UTC).minusDays(2).toInstant().toEpochMilli())
        .addRule(ruleWithPastDate)
        .setObjectID(123456L)
        .setUpdateID(78910L)
        .build();
    
    LifecycleConfiguration proto = config.getProtobuf();
    OmLifecycleConfiguration configFromProto = assertDoesNotThrow(() ->
        OmLifecycleConfiguration.getFromProtobuf(proto));
    assertDoesNotThrow(configFromProto::valid);
  }

  @ParameterizedTest
  @CsvSource({"false, , value", "false, key,", "false, ,", "true, , value", "true, key,"})
  public void testTagPresenceValidation(boolean useAnd, String key, String value) {
    OmLCFilter filter;
    String expectedMessage;
    if (useAnd) {
      OmLifecycleRuleAndOperator and = new OmLifecycleRuleAndOperator.Builder()
          .setPrefix("prefix")
          .addTag(key, value)
          .build();
      filter = new OmLCFilter.Builder().setAndOperator(and).build();
      expectedMessage = key == null ? "A Tag's Key must be a length between 1 and" : "A Tag must have a Value.";
    } else {
      filter = new OmLCFilter.Builder().setTag(key, value).build();
      expectedMessage = "A Tag must have a Key and a Value.";
    }
    assertOMException(() -> configurationWithFilter(filter).build(), INVALID_REQUEST, expectedMessage);
  }

  @Test
  public void testValidTagPresence() {
    OmLCFilter emptyFilter = new OmLCFilter.Builder().build();
    OmLCFilter emptyValue = new OmLCFilter.Builder()
        .setTag("key", "")
        .build();
    OmLifecycleRuleAndOperator and = new OmLifecycleRuleAndOperator.Builder()
        .setPrefix("prefix")
        .addTag("key", "")
        .build();
    assertDoesNotThrow(() -> configurationWithFilter(emptyFilter).build());
    assertDoesNotThrow(() -> configurationWithFilter(emptyValue).build());
    assertDoesNotThrow(() -> configurationWithFilter(new OmLCFilter.Builder().setAndOperator(and).build()).build());
  }

  @Test
  public void testGetAbortInfo() throws Exception {
    OmLifecycleConfiguration config = configurationWithRules(
        abortRule("disabled-1d", false, "logs/", null, 1),
        getOmLCRuleBuilder("expire-1d", "logs/", true, 1, null).build(),
        abortRule("other-prefix-1d", true, "tmp/", null, 1),
        abortRule("other-prefix-tag-1d", true, null, getOmLCFilterBuilder(null, null,
            getOmLCAndOperatorBuilder("tmp/", ImmutableMap.of("env", "dev")).build()).build(), 1),
        abortRule("abort-7d", true, "logs/", null, 7),
        abortRule("abort-3d", true, null, getOmLCFilterBuilder("logs/a", null, null).build(), 3),
        abortRule("abort-3d-listed-later", true, "logs/", null, 3));

    // The only rule with a tag filter has another prefix, so the open key is not read.
    LifecycleAbortInfo abortInfo = config.getAbortInfo("logs/a.bin", MPU_CREATION_TIME, () -> {
      throw new AssertionError("open key read");
    });

    assertEquals(Instant.parse("2026-11-29T01:26:16Z"), abortInfo.getAbortTime());
    assertEquals("abort-3d", abortInfo.getRuleId());
    LifecycleAbortInfo fromProto = LifecycleAbortInfo.getFromProtobuf(abortInfo.getProtobuf());
    assertEquals(abortInfo.getAbortTime(), fromProto.getAbortTime());
    assertEquals(abortInfo.getRuleId(), fromProto.getRuleId());
    assertNull(config.getAbortInfo("data/a.bin", MPU_CREATION_TIME, () -> null));

    // A configuration read from the lifecycle configuration table has not been validated.
    assertEquals(abortInfo.getAbortTime(), OmLifecycleConfiguration.getFromProtobuf(config.getProtobuf())
        .getAbortInfo("logs/a.bin", MPU_CREATION_TIME, () -> null).getAbortTime());
  }

  @Test
  public void testGetAbortInfoWithTagFilter() throws Exception {
    OmLifecycleConfiguration config = configurationWithRules(
        abortRule("abort-dev-2d", true, null, getOmLCFilterBuilder(null, new Tag("env", "dev"), null).build(), 2),
        abortRule("abort-team-1d", true, null, getOmLCFilterBuilder(null, new Tag("team", "x"), null).build(), 1),
        abortRule("abort-tmp-dev-1d", true, null, getOmLCFilterBuilder(null, null,
            getOmLCAndOperatorBuilder("tmp/", ImmutableMap.of("env", "dev")).build()).build(), 1),
        abortRule("abort-7d", true, "logs/", null, 7));
    AtomicInteger openKeyReads = new AtomicInteger();

    // Of the rules with a tag filter only the first matches: the second has another tag, the third another prefix.
    // The open key is read once.
    LifecycleAbortInfo abortInfo = config.getAbortInfo("logs/a.bin", MPU_CREATION_TIME, () -> {
      openKeyReads.incrementAndGet();
      return keyInfo("logs/a.bin", Collections.singletonMap("env", "dev"), MPU_CREATION_TIME);
    });
    assertEquals(Instant.parse("2026-11-28T01:26:16Z"), abortInfo.getAbortTime());
    assertEquals("abort-dev-2d", abortInfo.getRuleId());
    assertEquals(1, openKeyReads.get());

    // A rule with an And filter matches a multipart upload that has both its prefix and its tag.
    assertEquals("abort-tmp-dev-1d", config.getAbortInfo("tmp/a.bin", MPU_CREATION_TIME,
        () -> keyInfo("tmp/a.bin", Collections.singletonMap("env", "dev"), MPU_CREATION_TIME)).getRuleId());

    // A multipart upload without an open key matches no rule with a tag filter; the read is still not repeated.
    openKeyReads.set(0);
    assertEquals("abort-7d", config.getAbortInfo("logs/a.bin", MPU_CREATION_TIME, () -> {
      openKeyReads.incrementAndGet();
      return null;
    }).getRuleId());
    assertEquals(1, openKeyReads.get());
  }

  private OmLifecycleConfiguration.Builder configurationWithFilter(OmLCFilter filter) {
    OmLCRule rule = new OmLCRule.Builder()
        .setId("rule")
        .setFilter(filter)
        .setAction(new OmLCExpiration.Builder().setDays(1).build())
        .build();
    return getOmLifecycleConfiguration("volume", "bucket", Collections.singletonList(rule));
  }

  @Test
  public void testGetExpiration() throws OMException {
    long modificationTime = Instant.parse("2026-11-25T10:30:00Z").toEpochMilli();
    OmLifecycleConfiguration lcc = getOmLifecycleConfiguration("volume", "bucket", Arrays.asList(
        getOmLCRuleBuilder("late", "", true, 10, null).build(),
        getOmLCRuleBuilder("logs", "logs/", true, 2, null).build(),
        getOmLCRuleBuilder("logs-late", "logs/", true, 7, null).build(),
        getOmLCRuleBuilder("disabled", "", false, 1, null).build(),
        getOmLCRuleBuilder("tag", null, true, 5,
            getOmLCFilterBuilder(null, new Tag("k", "v"), null).build()).build(),
        getOmLCRuleBuilder("and", null, true, 3, getOmLCFilterBuilder(null, null,
            getOmLCAndOperatorBuilder("data/", ImmutableMap.of("k", "v")).build()).build()).build()))
        .build();

    // Earliest matching enabled rule wins, wherever it is in the list; the disabled rule is ignored.
    assertExpiration("logs", "2026-11-28T00:00:00Z", lcc, "logs/a", Collections.emptyMap(), modificationTime);
    assertExpiration("late", "2026-12-06T00:00:00Z", lcc, "other/a", Collections.emptyMap(), modificationTime);
    assertExpiration("tag", "2026-12-01T00:00:00Z", lcc, "other/a", ImmutableMap.of("k", "v"), modificationTime);
    assertExpiration("and", "2026-11-29T00:00:00Z", lcc, "data/a", ImmutableMap.of("k", "v"), modificationTime);
    assertExpiration("late", "2026-12-06T00:00:00Z", lcc, "data/a", ImmutableMap.of("k", "x"), modificationTime);

    OmLifecycleConfiguration noMatch = getOmLifecycleConfiguration("volume", "bucket", Arrays.asList(
        getOmLCRuleBuilder("logs", "logs/", true, 2, null).build(),
        getOmLCRuleBuilder("disabled", "", false, 1, null).build(),
        // A rule without an Expiration action is skipped even if it matches the key.
        getOmLCRuleBuilder("abort-mpu", "", true, 0, null)
            .setAction(new OmLCAbortIncompleteMultipartUpload.Builder().setDaysAfterInitiation(1).build()).build()))
        .build();
    assertNull(noMatch.getExpiration(keyInfo("other/a", Collections.emptyMap(), modificationTime), "other/a"));
  }

  @Test
  public void testGetExpirationSkipsExpiryBeyondEpochMillis() throws OMException {
    long modificationTime = Instant.parse("2026-11-25T10:30:00Z").toEpochMilli();
    OmLCRule farFuture = getOmLCRuleBuilder("far-future", "", true, 0, null)
        .setAction(new OmLCExpiration.Builder().setDate("+300000000-01-01T00:00:00Z").build()).build();

    OmLifecycleConfiguration onlyFarFuture = getOmLifecycleConfiguration("volume", "bucket",
        Collections.singletonList(farFuture)).build();
    assertNull(onlyFarFuture.getExpiration(keyInfo("logs/a", Collections.emptyMap(), modificationTime), "logs/a"));

    // Another matching rule still gives the expiration.
    OmLifecycleConfiguration withDays = getOmLifecycleConfiguration("volume", "bucket", Arrays.asList(
        farFuture, getOmLCRuleBuilder("logs", "logs/", true, 2, null).build())).build();
    assertExpiration("logs", "2026-11-28T00:00:00Z", withDays, "logs/a", Collections.emptyMap(), modificationTime);
  }

  private static void assertExpiration(String ruleId, String expiryTime, OmLifecycleConfiguration lcc,
      String keyName, Map<String, String> tags, long modificationTime) {
    LifecycleExpirationInfo expiration = lcc.getExpiration(keyInfo(keyName, tags, modificationTime), keyName);
    assertNotNull(expiration);
    assertEquals(ruleId, expiration.getRuleId());
    assertEquals(Instant.parse(expiryTime), expiration.getExpiryTime());

    LifecycleExpirationInfo fromProto = LifecycleExpirationInfo.getFromProtobuf(expiration.getProtobuf());
    assertEquals(expiration.getRuleId(), fromProto.getRuleId());
    assertEquals(expiration.getExpiryTime(), fromProto.getExpiryTime());
  }

  private static OmKeyInfo keyInfo(String keyName, Map<String, String> tags, long modificationTime) {
    return new OmKeyInfo.Builder()
        .setVolumeName("volume")
        .setBucketName("bucket")
        .setKeyName(keyName)
        .setModificationTime(modificationTime)
        .setTags(tags)
        .build();
  }

  private static OmLCRule abortRule(String id, boolean enabled, String prefix, OmLCFilter filter, int days) {
    return new OmLCRule.Builder()
        .setId(id)
        .setEnabled(enabled)
        .setPrefix(prefix)
        .setFilter(filter)
        .setAction(new OmLCAbortIncompleteMultipartUpload.Builder().setDaysAfterInitiation(days).build())
        .build();
  }

  private static OmLifecycleConfiguration configurationWithRules(OmLCRule... rules) {
    return getOmLifecycleConfiguration("volume", "bucket", Arrays.asList(rules))
        .setCreationTime(System.currentTimeMillis())
        .build();
  }
}
