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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Tests for retention validation and expiration calculations.
 */
class TestRetentionUtil {
  private static final long REQUEST_TIME = Instant.parse("2026-11-26T00:00:00Z").toEpochMilli();

  @Test
  void validatesEventHoldDurationBounds() throws OMException {
    for (RetentionTimeUnit unit : RetentionTimeUnit.values()) {
      long maximum = unit == RetentionTimeUnit.DAYS ? 36_500 : 100;
      RetentionDuration valid = rule(unit, maximum);
      RetentionDuration invalid = rule(unit, maximum + 1);
      RetentionUtil.validateBucketRetention(new BucketRetention(RetentionMode.GOVERNANCE, null, valid), REQUEST_TIME);
      RetentionUtil.validateBucketRetention(new BucketRetention(RetentionMode.GOVERNANCE, invalid, null), REQUEST_TIME);
      RetentionUtil.validateObjectRetention(new ObjectRetention(RetentionMode.GOVERNANCE, 0,
          new EventHold(true, valid)), 100);
      for (RetentionDuration invalidHold : new RetentionDuration[]{invalid, rule(unit, 0), rule(unit, -1)}) {
        assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateBucketRetention(
            new BucketRetention(RetentionMode.GOVERNANCE, null, invalidHold), REQUEST_TIME));
        assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateObjectRetention(
            new ObjectRetention(RetentionMode.GOVERNANCE, 0, new EventHold(true, invalidHold)), 100));
      }
    }
  }

  @Test
  void calculatesDaysAndCalendarYearsInUtc() {
    long start = Instant.parse("2024-02-29T12:34:56.789Z").toEpochMilli();
    assertEquals(Instant.parse("2024-03-01T12:34:56.789Z").toEpochMilli(),
        RetentionUtil.calculateRetainUntilDate(rule(RetentionTimeUnit.DAYS, 1), start));
    assertEquals(Instant.parse("2025-02-28T12:34:56.789Z").toEpochMilli(),
        RetentionUtil.calculateRetainUntilDate(rule(RetentionTimeUnit.YEARS, 1), start));
  }

  @Test
  void validatesBucketRetentionDuration() throws OMException {
    assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, null, null), REQUEST_TIME));
    RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, rule(RetentionTimeUnit.DAYS, 1), null), REQUEST_TIME);
    assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, rule(RetentionTimeUnit.DAYS, 0), null), REQUEST_TIME));
    assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, rule(RetentionTimeUnit.DAYS, -1), null), REQUEST_TIME));
  }

  @Test
  void rejectsBucketRetentionDurationOverflow() throws OMException {
    assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, rule(RetentionTimeUnit.YEARS, 300_000_000), null), REQUEST_TIME));
    long maxDays = (Long.MAX_VALUE - REQUEST_TIME) / 86_400_000;
    RetentionDuration maxDuration = rule(RetentionTimeUnit.DAYS, maxDays);
    RetentionDuration overflowingDuration = rule(RetentionTimeUnit.DAYS, maxDays + 1);
    RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, maxDuration, null), REQUEST_TIME);
    assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, overflowingDuration, null), REQUEST_TIME));
    assertEquals(REQUEST_TIME + maxDays * 86_400_000,
        RetentionUtil.calculateRetainUntilDate(maxDuration, REQUEST_TIME));
    assertThrows(IllegalArgumentException.class,
        () -> RetentionUtil.calculateRetainUntilDate(overflowingDuration, REQUEST_TIME));
  }

  @Test
  void validatesDefaultEventHoldAgainstRetentionDuration() throws OMException {
    RetentionDuration thirtyDays = rule(RetentionTimeUnit.DAYS, 30);
    RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, thirtyDays, thirtyDays), REQUEST_TIME);
    OMException error = assertThrows(OMException.class, () -> RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, thirtyDays, rule(RetentionTimeUnit.DAYS, 31)), REQUEST_TIME));
    assertEquals(INVALID_REQUEST, error.getResult());
    RetentionDuration oneYear = rule(RetentionTimeUnit.YEARS, 1);
    RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, oneYear, rule(RetentionTimeUnit.DAYS, 365)), REQUEST_TIME);
    assertThrows(OMException.class, () -> RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, oneYear, rule(RetentionTimeUnit.DAYS, 366)), REQUEST_TIME));
  }

  @Test
  void validatesYearEventHoldAgainstDayRetentionAcrossLeapYear() throws OMException {
    long start = Instant.parse("2024-01-01T00:00:00Z").toEpochMilli();
    RetentionDuration oneYear = rule(RetentionTimeUnit.YEARS, 1);
    RetentionDuration days365 = rule(RetentionTimeUnit.DAYS, 365);
    RetentionDuration days366 = rule(RetentionTimeUnit.DAYS, 366);
    assertThrows(OMException.class, () -> RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, days365, oneYear), REQUEST_TIME));
    RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, days366, oneYear), REQUEST_TIME);
    RetentionUtil.validateObjectRetention(new ObjectRetention(RetentionMode.GOVERNANCE,
        RetentionUtil.calculateRetainUntilDate(days366, start), new EventHold(true, oneYear)), start);
  }

  @Test
  void validatesDayEventHoldAgainstYearRetentionAcrossNonLeapCentury() throws OMException {
    RetentionDuration fourYears = rule(RetentionTimeUnit.YEARS, 4);
    RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, fourYears, rule(RetentionTimeUnit.DAYS, 1460)), REQUEST_TIME);
    assertThrows(OMException.class, () -> RetentionUtil.validateBucketRetention(
        new BucketRetention(RetentionMode.GOVERNANCE, fourYears, rule(RetentionTimeUnit.DAYS, 1461)), REQUEST_TIME));
  }

  @Test
  void rejectsInvalidCalculationInputsAndOverflow() {
    assertThrows(IllegalArgumentException.class, () -> RetentionUtil.calculateRetainUntilDate(null, 0));
    assertThrows(IllegalArgumentException.class,
        () -> RetentionUtil.calculateRetainUntilDate(rule(RetentionTimeUnit.DAYS, 0), 0));
    assertThrows(IllegalArgumentException.class,
        () -> RetentionUtil.calculateRetainUntilDate(rule(RetentionTimeUnit.DAYS, 1), -1));
    assertThrows(IllegalArgumentException.class,
        () -> RetentionUtil.calculateRetainUntilDate(rule(RetentionTimeUnit.DAYS, Long.MAX_VALUE), 0));
    assertThrows(IllegalArgumentException.class,
        () -> RetentionUtil.calculateRetainUntilDate(rule(RetentionTimeUnit.DAYS, 1), Long.MAX_VALUE));
    assertThrows(IllegalArgumentException.class,
        () -> RetentionUtil.calculateRetainUntilDate(rule(RetentionTimeUnit.YEARS, Long.MAX_VALUE), 0));
  }

  @Test
  void validatesExpirationBoundary() {
    assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateObjectRetention(
        new ObjectRetention(RetentionMode.GOVERNANCE, 0, null), 100));
    RetentionUtil.validateObjectRetention(new ObjectRetention(RetentionMode.GOVERNANCE, 101, null), 100);
    for (long date : new long[]{100, 99, -1}) {
      assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateObjectRetention(
          new ObjectRetention(RetentionMode.GOVERNANCE, date, null), 100));
    }
  }

  @Test
  void validatesExpirationWithActiveEventHold() {
    long now = 100;
    EventHold hold = new EventHold(true, rule(RetentionTimeUnit.DAYS, 30));
    long minimumDate = now + 30 * 86_400_000L;
    RetentionUtil.validateObjectRetention(new ObjectRetention(RetentionMode.GOVERNANCE, 0, hold), now);
    RetentionUtil.validateObjectRetention(new ObjectRetention(RetentionMode.GOVERNANCE, minimumDate, hold), now);
    assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateObjectRetention(
        new ObjectRetention(RetentionMode.GOVERNANCE, minimumDate - 1, hold), now));
    assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateObjectRetention(
        new ObjectRetention(RetentionMode.GOVERNANCE, now + 1, new EventHold(true, null)), now));
  }

  @Test
  void validatesDisabledEventHold() {
    long now = 100;
    RetentionUtil.validateObjectRetention(
        new ObjectRetention(RetentionMode.GOVERNANCE, now + 1, new EventHold(false, null)), now);
    RetentionDuration duration = rule(RetentionTimeUnit.DAYS, 30);
    assertThrows(IllegalArgumentException.class, () -> RetentionUtil.validateObjectRetention(
        new ObjectRetention(RetentionMode.GOVERNANCE, now + 1, new EventHold(false, duration)), now));
  }

  private static RetentionDuration rule(RetentionTimeUnit unit, long duration) {
    return new RetentionDuration(unit, duration);
  }
}
