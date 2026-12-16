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

import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlElement;
import javax.xml.bind.annotation.XmlRootElement;
import org.apache.hadoop.ozone.s3.util.S3Consts;

/**
 * Request body of CreateBucket. Only the bucket type is read, other elements are ignored.
 */
@XmlAccessorType(XmlAccessType.FIELD)
@XmlRootElement(name = "CreateBucketConfiguration", namespace = S3Consts.S3_XML_NAMESPACE)
public class CreateBucketConfiguration {

  @XmlElement(name = "Bucket")
  private BucketInfo bucket;

  /**
   * Returns the requested bucket type, or null if the request does not specify one.
   */
  public String getBucketType() {
    return bucket == null ? null : bucket.type;
  }

  /**
   * JAXB entity for the Bucket element.
   */
  @XmlAccessorType(XmlAccessType.FIELD)
  @XmlRootElement(name = "Bucket")
  public static class BucketInfo {

    @XmlElement(name = "Type")
    private String type;
  }
}
