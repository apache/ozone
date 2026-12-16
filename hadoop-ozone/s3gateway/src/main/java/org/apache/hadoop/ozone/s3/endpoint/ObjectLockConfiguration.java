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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;

import jakarta.annotation.Nullable;
import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlElement;
import javax.xml.bind.annotation.XmlRootElement;
import org.apache.hadoop.ozone.om.helpers.BucketRetention;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit;

/**
 * XML representation of a bucket Object Lock configuration.
 */
@XmlRootElement(name = "ObjectLockConfiguration")
@XmlAccessorType(XmlAccessType.FIELD)
final class ObjectLockConfiguration {
  @XmlElement(name = "ObjectLockEnabled")
  private String enabled;
  @XmlElement(name = "Rule")
  private Rule rule;

  static ObjectLockConfiguration fromBucketRetention(@Nullable BucketRetention retention) {
    ObjectLockConfiguration configuration = new ObjectLockConfiguration();
    configuration.enabled = "Enabled";
    if (retention != null) {
      DefaultRetention defaultRetention = new DefaultRetention();
      defaultRetention.mode = retention.getRetentionMode().name();
      defaultRetention.setDuration(retention.getDuration());
      if (retention.getDefaultEventHold() != null) {
        defaultRetention.eventHold = new Duration();
        defaultRetention.eventHold.setDuration(retention.getDefaultEventHold());
      }
      configuration.rule = new Rule();
      configuration.rule.defaultRetention = defaultRetention;
    }
    return configuration;
  }

  @Nullable
  BucketRetention toBucketRetention(String bucketName) {
    if (!"Enabled".equals(enabled)) {
      throw newError(MALFORMED_XML, bucketName).withMessage("ObjectLockEnabled must be Enabled");
    }
    if (rule == null) {
      return null;
    }
    DefaultRetention retention = rule.defaultRetention;
    if (retention == null || retention.mode == null) {
      throw newError(MALFORMED_XML, bucketName).withMessage("Rule requires DefaultRetention with a Mode");
    }

    RetentionDuration fixed = retention.toDuration(bucketName);
    RetentionDuration eventHold = retention.eventHold == null ? null : retention.eventHold.toDuration(bucketName);
    if (retention.eventHold != null && eventHold == null) {
      throw newError(MALFORMED_XML, bucketName).withMessage("DefaultEventHold requires Days or Years");
    }

    RetentionMode mode;
    try {
      mode = RetentionMode.valueOf(retention.mode);
    } catch (IllegalArgumentException e) {
      throw newError(MALFORMED_XML, bucketName, e).withMessage("Mode must be GOVERNANCE or COMPLIANCE");
    }
    return new BucketRetention(mode, fixed, eventHold);
  }

  @XmlAccessorType(XmlAccessType.FIELD)
  private static final class Rule {
    @XmlElement(name = "DefaultRetention")
    private DefaultRetention defaultRetention;
  }

  @XmlAccessorType(XmlAccessType.FIELD)
  private static final class DefaultRetention extends Duration {
    @XmlElement(name = "Mode")
    private String mode;
    @XmlElement(name = "DefaultEventHold")
    private Duration eventHold;
  }

  @XmlAccessorType(XmlAccessType.FIELD)
  private static class Duration {
    @XmlElement(name = "Days")
    private String days;
    @XmlElement(name = "Years")
    private String years;

    void setDuration(RetentionDuration duration) {
      if (duration != null) {
        String value = Long.toString(duration.getDuration());
        if (duration.getTimeUnit() == RetentionTimeUnit.DAYS) {
          days = value;
        } else {
          years = value;
        }
      }
    }

    RetentionDuration toDuration(String bucketName) {
      if (days == null && years == null) {
        return null;
      }
      if (days != null && years != null) {
        throw newError(MALFORMED_XML, bucketName).withMessage("Specify either Days or Years");
      }

      RetentionTimeUnit unit = days == null ? RetentionTimeUnit.YEARS : RetentionTimeUnit.DAYS;
      String value = days == null ? years : days;
      try {
        return new RetentionDuration(unit, Long.parseLong(value.trim()));
      } catch (NumberFormatException e) {
        throw newError(MALFORMED_XML, bucketName, e).withMessage("Days or Years must be an integer");
      }
    }
  }
}
