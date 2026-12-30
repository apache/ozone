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

package org.apache.hadoop.ozone.s3.endpoint;

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_XML_NAMESPACE;

import java.io.InputStream;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.function.Supplier;
import javax.ws.rs.WebApplicationException;
import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlElement;
import javax.xml.bind.annotation.XmlRootElement;
import org.apache.hadoop.ozone.om.helpers.EventHold;
import org.apache.hadoop.ozone.om.helpers.ObjectRetention;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.om.helpers.RetentionUtil;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit;
import org.apache.hadoop.util.Time;
import org.apache.ratis.util.MemoizedSupplier;

/** XML request body for PutObjectRetention. */
@XmlAccessorType(XmlAccessType.FIELD)
@XmlRootElement(name = "Retention", namespace = S3_XML_NAMESPACE)
final class PutObjectRetentionRequest {
  private static final Supplier<MessageUnmarshaller<PutObjectRetentionRequest>> UNMARSHALLER =
      MemoizedSupplier.valueOf(() -> new MessageUnmarshaller<PutObjectRetentionRequest>(
          PutObjectRetentionRequest.class) {
        @Override
        protected XmlNamespaceFilter createNamespaceFilter() {
          return new RetentionXmlFilter();
        }
      });

  @XmlElement(name = "Mode")
  private String mode;
  @XmlElement(name = "RetainUntilDate")
  private String retainUntilDate;
  @XmlElement(name = "EventHold")
  private String eventHold;
  @XmlElement(name = "EventHoldDuration")
  private Duration eventHoldDuration;

  static ObjectRetention read(InputStream body, String keyName) {
    PutObjectRetentionRequest request;
    try {
      request = UNMARSHALLER.get().readFrom(body);
    } catch (WebApplicationException e) {
      throw newError(MALFORMED_XML, keyName, e);
    }
    return request.toObjectRetention(keyName);
  }

  private ObjectRetention toObjectRetention(String keyName) {
    if (mode == null) {
      if (retainUntilDate == null && eventHold == null && eventHoldDuration == null) {
        return ObjectRetention.empty();
      }
      throw newError(MALFORMED_XML, keyName).withMessage("Retention requires Mode");
    }
    long date = parseDate(keyName);
    boolean holdEnabled = "ON".equals(eventHold);
    if (eventHold != null && !holdEnabled && !"OFF".equals(eventHold)) {
      throw newError(MALFORMED_XML, keyName).withMessage("EventHold must be ON or OFF");
    }
    if (eventHoldDuration != null && !holdEnabled) {
      throw newError(INVALID_REQUEST, keyName).withMessage("EventHoldDuration requires EventHold=ON");
    }
    if (holdEnabled && eventHoldDuration == null) {
      throw newError(MALFORMED_XML, keyName).withMessage("EventHold=ON requires EventHoldDuration");
    }

    ObjectRetention retention;
    try {
      RetentionMode retentionMode = RetentionMode.valueOf(mode);
      EventHold hold = eventHold == null ? null
          : new EventHold(holdEnabled, eventHoldDuration == null ? null : eventHoldDuration.toDuration());
      retention = new ObjectRetention(retentionMode, date, hold);
    } catch (IllegalArgumentException e) {
      throw newError(MALFORMED_XML, keyName, e).withMessage(e.getMessage());
    }
    try {
      RetentionUtil.validateObjectRetentionFields(retention);
    } catch (IllegalArgumentException e) {
      throw newError(INVALID_REQUEST, keyName, e).withMessage(e.getMessage());
    }
    if (date != 0) {
      long now = Time.now();
      if (date <= now) {
        throw newError(INVALID_REQUEST, keyName).withMessage("Retention expiration time must be in the future");
      }
      if (holdEnabled && date < RetentionUtil.calculateRetainUntilDate(retention.getEventHold().getDuration(), now)) {
        throw newError(INVALID_ARGUMENT, keyName)
            .withMessage("RetainUntilDate must be at least the event hold duration from now");
      }
    }
    return retention;
  }

  private long parseDate(String keyName) {
    if (retainUntilDate == null) {
      return 0;
    }
    long date;
    try {
      date = Instant.parse(retainUntilDate).toEpochMilli();
    } catch (DateTimeParseException | ArithmeticException e) {
      throw newError(MALFORMED_XML, keyName, e).withMessage("RetainUntilDate must be an ISO 8601 timestamp");
    }
    // Zero represents an omitted date and the protobuf date is unsigned.
    if (date <= 0) {
      throw newError(INVALID_REQUEST, keyName).withMessage("RetainUntilDate must be after the Unix epoch");
    }
    return date;
  }

  @XmlAccessorType(XmlAccessType.FIELD)
  private static final class Duration {
    @XmlElement(name = "Days")
    private String days;
    @XmlElement(name = "Years")
    private String years;

    RetentionDuration toDuration() {
      if ((days == null) == (years == null)) {
        throw new IllegalArgumentException("EventHoldDuration requires exactly one of Days or Years");
      }
      return days != null ? new RetentionDuration(RetentionTimeUnit.DAYS, Long.parseLong(days.trim()))
          : new RetentionDuration(RetentionTimeUnit.YEARS, Long.parseLong(years.trim()));
    }
  }
}
