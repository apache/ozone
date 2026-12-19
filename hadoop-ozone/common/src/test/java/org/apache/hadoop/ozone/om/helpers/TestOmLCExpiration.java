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
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleAction;
import org.junit.jupiter.api.Test;

/**
 * Test OmLCExpiration.
 */
class TestOmLCExpiration {

  @Test
  public void testCreateValidOmLCExpiration() {
    OmLCExpiration.Builder exp1 = new OmLCExpiration.Builder()
        .setDays(30);
    long currentTime = System.currentTimeMillis();
    assertDoesNotThrow(() -> exp1.build().valid(currentTime));

    OmLCExpiration.Builder exp2 = new OmLCExpiration.Builder()
        .setDate("2099-10-10T00:00:00Z");
    assertDoesNotThrow(() -> exp2.build().valid(currentTime));

    OmLCExpiration.Builder exp3 = new OmLCExpiration.Builder()
        .setDays(1);
    assertDoesNotThrow(() -> exp3.build().valid(currentTime));

    OmLCExpiration.Builder exp4 = new OmLCExpiration.Builder()
        .setDate("2099-12-31T00:00:00Z");
    assertDoesNotThrow(() -> exp4.build().valid(currentTime));

    OmLCExpiration.Builder exp5 = new OmLCExpiration.Builder()
        .setDate("2099-02-15T00:00:00.000Z");
    assertDoesNotThrow(() -> exp5.build().valid(currentTime));

    OmLCExpiration.Builder exp6 = new OmLCExpiration.Builder()
        .setDate("2042-04-02T00:00:00Z");
    assertDoesNotThrow(() -> exp6.build().valid(currentTime));

    OmLCExpiration.Builder exp7 = new OmLCExpiration.Builder()
        .setDate("2042-04-02T00:00:00+00:00");
    assertDoesNotThrow(() -> exp7.build().valid(currentTime));

    OmLCExpiration.Builder exp8 = new OmLCExpiration.Builder()
        .setDate("2099-12-31T00:00:00+00:00");
    assertDoesNotThrow(() -> exp8.build().valid(currentTime));

    OmLCExpiration.Builder exp9 = new OmLCExpiration.Builder()
        .setDate("2099-12-31T23:00:00-01:00");
    assertDoesNotThrow(() -> exp9.build().valid(currentTime));

    OmLCExpiration.Builder exp10 = new OmLCExpiration.Builder()
        .setDate("2100-01-01T01:00:00+01:00");
    assertDoesNotThrow(() -> exp10.build().valid(currentTime));

    OmLCExpiration.Builder exp11 = new OmLCExpiration.Builder()
        .setDate("2099-12-31T12:00:00-12:00");
    assertDoesNotThrow(() -> exp11.build().valid(currentTime));

    OmLCExpiration.Builder exp12 = new OmLCExpiration.Builder()
        .setDate("2100-01-01T12:00:00+12:00");
    assertDoesNotThrow(() -> exp12.build().valid(currentTime));
  }

  @Test
  public void testCreateInValidOmLCExpiration() {
    OmLCExpiration.Builder exp1 = new OmLCExpiration.Builder()
        .setDays(30)
        .setDate(getFutureDateString(100));
    long currentTime = System.currentTimeMillis();
    assertOMException(() -> exp1.build().valid(currentTime), INVALID_REQUEST,
        "Either 'days' or 'date' should be specified, but not both or neither.");

    OmLCExpiration.Builder exp2 = new OmLCExpiration.Builder()
        .setDays(-1);
    assertOMException(() -> exp2.build().valid(currentTime), INVALID_REQUEST,
        "'Days' for Expiration action must be a positive integer");

    OmLCExpiration.Builder exp3 = new OmLCExpiration.Builder()
        .setDate(null);
    assertOMException(() -> exp3.build().valid(currentTime), INVALID_REQUEST,
        "Either 'days' or 'date' should be specified, but not both or neither.");

    OmLCExpiration.Builder exp4 = new OmLCExpiration.Builder()
        .setDate("");
    assertOMException(() -> exp4.build().valid(currentTime), INVALID_REQUEST,
        "Either 'days' or 'date' should be specified, but not both or neither.");

    OmLCExpiration.Builder exp5 = new OmLCExpiration.Builder();
    assertOMException(() -> exp5.build().valid(currentTime), INVALID_REQUEST,
        "Either 'days' or 'date' should be specified, but not both or neither.");

    OmLCExpiration.Builder exp6 = new OmLCExpiration.Builder()
        .setDate("10-10-2099");
    assertOMException(() -> exp6.build().valid(currentTime), INVALID_REQUEST,
        "'Date' must be in ISO 8601 format");

    OmLCExpiration.Builder exp7 = new OmLCExpiration.Builder()
        .setDate("2099-12-31T00:00:00");
    assertOMException(() -> exp7.build().valid(currentTime), INVALID_REQUEST,
        "'Date' must be in ISO 8601 format");

    // Testing for date in the past with creation time
    OmLCExpiration.Builder exp8 = new OmLCExpiration.Builder()
        .setDate(getFutureDateString(-1));
    assertOMException(() -> exp8.build().valid(currentTime), INVALID_REQUEST,
        "'Date' must be in the future");

    OmLCExpiration.Builder exp9 = new OmLCExpiration.Builder()
        .setDays(0);
    assertOMException(() -> exp9.build().valid(currentTime), INVALID_REQUEST,
        "'Days' for Expiration action must be a positive integer");

    // 1 minute ago with creation time
    OmLCExpiration.Builder exp10 = new OmLCExpiration.Builder()
        .setDate(getFutureDateString(0, 0, -1));
    assertOMException(() -> exp10.build().valid(currentTime), INVALID_REQUEST,
        "'Date' must be in the future");
  }

  @Test
  public void testDateMustBeAtMidnightUTC() {
    // Acceptable date - midnight UTC
    long currentTime = System.currentTimeMillis();
    OmLCExpiration.Builder validExp = new OmLCExpiration.Builder()
        .setDate("2099-10-10T00:00:00Z");
    assertDoesNotThrow(() -> validExp.build().valid(currentTime));

    // Non-midnight UTC dates should be rejected
    OmLCExpiration.Builder exp1 = new OmLCExpiration.Builder()
        .setDate("2099-10-10T10:00:00Z");
    assertOMException(() -> exp1.build().valid(currentTime), INVALID_REQUEST, "'Date' must represent midnight UTC");

    OmLCExpiration.Builder exp2 = new OmLCExpiration.Builder()
        .setDate("2099-10-10T00:30:00Z");
    assertOMException(() -> exp2.build().valid(currentTime), INVALID_REQUEST, "'Date' must represent midnight UTC");

    OmLCExpiration.Builder exp3 = new OmLCExpiration.Builder()
        .setDate("2099-10-10T00:00:30Z");
    assertOMException(() -> exp3.build().valid(currentTime), INVALID_REQUEST, "'Date' must represent midnight UTC");

    OmLCExpiration.Builder exp4 = new OmLCExpiration.Builder()
        .setDate("2099-10-10T00:00:00.123Z");
    assertOMException(() -> exp4.build().valid(currentTime), INVALID_REQUEST, "'Date' must represent midnight UTC");

    // Non-UTC timezone should be rejected
    OmLCExpiration.Builder exp5 = new OmLCExpiration.Builder()
        .setDate("2099-10-10T00:00:00+01:00");
    assertOMException(() -> exp5.build().valid(currentTime), INVALID_REQUEST, "'Date' must represent midnight UTC");
  }

  @Test
  public void testValidationInTestMode() {
    long currentTime = System.currentTimeMillis();
    OmLCExpiration.setTest(true);
    try {
      // Days 0 and non-midnight UTC Date are allowed in test mode
      assertDoesNotThrow(() -> new OmLCExpiration.Builder().setDays(0).build().valid(currentTime));
      assertDoesNotThrow(() -> new OmLCExpiration.Builder().setDate("2099-10-10T10:00:00Z").build().valid(currentTime));

      // Negative Days and past Date are still rejected
      assertOMException(() -> new OmLCExpiration.Builder().setDays(-1).build().valid(currentTime), INVALID_REQUEST,
          "'Days' for Expiration action must be a positive integer");
      assertOMException(() -> new OmLCExpiration.Builder().setDate(getFutureDateString(-1)).build().valid(currentTime),
          INVALID_REQUEST, "'Date' must be in the future");
    } finally {
      OmLCExpiration.setTest(false);
    }
  }

  @Test
  public void testIsExpiredWithDate() throws OMException {
    long now = System.currentTimeMillis();
    long beforeDate = Instant.parse("2019-12-31T00:00:00Z").toEpochMilli();

    // The date has not arrived yet, so no key is expired, no matter when it was modified.
    OmLCExpiration futureDate = new OmLCExpiration.Builder().setDate("2099-10-10T00:00:00Z").build();
    futureDate.valid(now);
    assertFalse(futureDate.isExpired(beforeDate));
    assertFalse(futureDate.isExpired(now));

    // The date has passed, so every key is expired, including keys modified after the date.
    OmLCExpiration pastDate = new OmLCExpiration.Builder().setDate("2020-01-01T00:00:00Z").build();
    pastDate.valid(beforeDate);
    assertTrue(pastDate.isExpired(beforeDate));
    assertTrue(pastDate.isExpired(now));
  }

  @Test
  public void testIsExpiredWithDaysRoundsUpToMidnight() throws OMException {
    Instant todayMidnight = Instant.now().truncatedTo(ChronoUnit.DAYS);
    OmLCExpiration oneDay = new OmLCExpiration.Builder().setDays(1).build();
    oneDay.valid(System.currentTimeMillis());

    // Modified yesterday at 01:00 UTC: one day later is today at 01:00, rounded up to midnight tonight.
    assertFalse(oneDay.isExpired(todayMidnight.minus(23, ChronoUnit.HOURS).toEpochMilli()));
    // Modified two days ago at midnight UTC: expired at midnight yesterday, no rounding needed.
    assertTrue(oneDay.isExpired(todayMidnight.minus(2, ChronoUnit.DAYS).toEpochMilli()));
  }

  @Test
  public void testIsExpiredWithZeroDaysInTestMode() throws OMException {
    OmLCExpiration.setTest(true);
    try {
      OmLCExpiration zeroDays = new OmLCExpiration.Builder().setDays(0).build();
      zeroDays.valid(System.currentTimeMillis());
      // Keys expire immediately, not at the next midnight UTC.
      assertTrue(zeroDays.isExpired(System.currentTimeMillis() - 1000));
    } finally {
      OmLCExpiration.setTest(false);
    }
  }

  @Test
  public void testProtobufConversion() throws OMException {
    // Only Days
    OmLCExpiration expDays = new OmLCExpiration.Builder()
        .setDays(30)
        .build();
    LifecycleAction protoFromDays = expDays.getProtobuf();
    OmLCExpiration expFromProto = OmLCExpiration.getFromProtobuf(
        protoFromDays.getExpiration());
    assertEquals(30, expFromProto.getDays());
    assertNull(expFromProto.getDate());

    // Only Date
    String dateStr = "2099-10-10T00:00:00Z";
    OmLCExpiration expDate = new OmLCExpiration.Builder()
        .setDate(dateStr)
        .build();
    LifecycleAction protoFromDate = expDate.getProtobuf();
    OmLCExpiration expFromProto2 = OmLCExpiration.getFromProtobuf(
        protoFromDate.getExpiration());
    assertNull(expFromProto2.getDays());
    assertEquals(dateStr, expFromProto2.getDate());
  }

  @Test
  public void testGetExpiryTime() {
    long modificationTime = Instant.parse("2026-11-25T10:30:00Z").toEpochMilli();
    // Days: modification time plus the days, rounded up to the next midnight UTC.
    assertEquals(Instant.parse("2026-11-27T00:00:00Z"),
        new OmLCExpiration.Builder().setDays(1).build().getExpiryTime(modificationTime));
    long midnight = Instant.parse("2026-11-25T00:00:00Z").toEpochMilli();
    assertEquals(Instant.parse("2026-11-28T00:00:00Z"),
        new OmLCExpiration.Builder().setDays(3).build().getExpiryTime(midnight));
    // Days 0 (test mode only): the modification time itself, without rounding.
    assertEquals(Instant.ofEpochMilli(modificationTime),
        new OmLCExpiration.Builder().setDays(0).build().getExpiryTime(modificationTime));
    // Date: the configured date.
    assertEquals(Instant.parse("2027-01-05T00:00:00Z"),
        new OmLCExpiration.Builder().setDate("2027-01-05T00:00:00Z").build().getExpiryTime(modificationTime));
    assertNull(new OmLCExpiration.Builder().setDate("invalid").build().getExpiryTime(modificationTime));
    assertNull(new OmLCExpiration.Builder().build().getExpiryTime(modificationTime));
  }
}
