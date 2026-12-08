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

import java.time.Instant;
import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlElement;
import javax.xml.bind.annotation.XmlRootElement;
import javax.xml.bind.annotation.adapters.XmlJavaTypeAdapter;
import org.apache.hadoop.ozone.om.helpers.EventHold;
import org.apache.hadoop.ozone.om.helpers.ObjectRetention;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit;
import org.apache.hadoop.ozone.s3.commontypes.IsoDateAdapter;
import org.apache.hadoop.ozone.s3.util.S3Consts;

/**
 * S3 object retention.
 */
@XmlAccessorType(XmlAccessType.FIELD)
@XmlRootElement(name = "Retention", namespace = S3Consts.S3_XML_NAMESPACE)
public class S3ObjectRetention {

  @XmlElement(name = "Mode")
  private String mode;

  @XmlJavaTypeAdapter(IsoDateAdapter.class)
  @XmlElement(name = "RetainUntilDate")
  private Instant retainUntilDate;

  @XmlElement(name = "EventHold")
  private String eventHold;

  @XmlElement(name = "EventHoldDuration")
  private EventHoldDuration eventHoldDuration;

  public S3ObjectRetention() {

  }

  /**
   * An event hold that was never set is omitted, a released one is {@code OFF} without a duration.
   */
  public static S3ObjectRetention fromObjectRetention(ObjectRetention retention) {
    S3ObjectRetention result = new S3ObjectRetention();
    result.mode = retention.getRetentionMode().name();
    result.retainUntilDate = Instant.ofEpochMilli(retention.getRetentionDate());
    EventHold hold = retention.getEventHold();
    if (hold != null) {
      result.eventHold = hold.getEnabled() ? "ON" : "OFF";
      if (hold.getEnabled()) {
        result.eventHoldDuration = new EventHoldDuration(hold.getDuration());
      }
    }
    return result;
  }

  public String getMode() {
    return mode;
  }

  public Instant getRetainUntilDate() {
    return retainUntilDate;
  }

  public String getEventHold() {
    return eventHold;
  }

  public EventHoldDuration getEventHoldDuration() {
    return eventHoldDuration;
  }

  /**
   * Entity for child element EventHoldDuration.
   */
  @XmlAccessorType(XmlAccessType.FIELD)
  @XmlRootElement(name = "EventHoldDuration")
  public static class EventHoldDuration {

    @XmlElement(name = "Days")
    private Long days;

    @XmlElement(name = "Years")
    private Long years;

    public EventHoldDuration() {
    }

    public EventHoldDuration(RetentionDuration duration) {
      if (duration.getTimeUnit() == RetentionTimeUnit.YEARS) {
        years = duration.getDuration();
      } else {
        days = duration.getDuration();
      }
    }

    public Long getDays() {
      return days;
    }

    public Long getYears() {
      return years;
    }
  }
}
