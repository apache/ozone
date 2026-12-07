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

package org.apache.hadoop.ozone.container.common.volume;

import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_DEFAULT_STORAGE_TYPE;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_DEFAULT_STORAGE_TYPE_DEFAULT;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_VOLUME_CHOOSING_POLICY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.STORAGE_POLICY;

import java.util.concurrent.locks.ReentrantLock;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.conf.FeatureSelector;
import org.apache.hadoop.ozone.container.common.interfaces.VolumeChoosingPolicy;
import org.apache.ratis.util.ReflectionUtils;

/**
 * A factory to create volume choosing policy instance based on configuration
 * property {@link HddsConfigKeys#HDDS_DATANODE_VOLUME_CHOOSING_POLICY}.
 * When storage policy is enabled, the configured policy is wrapped in a
 * {@link StorageTypeVolumeChoosingPolicy}, which uses the storage type in
 * {@link HddsConfigKeys#HDDS_DATANODE_DEFAULT_STORAGE_TYPE} when a request has none.
 */
public final class VolumeChoosingPolicyFactory {

  private static final Class<? extends VolumeChoosingPolicy>
      DEFAULT_VOLUME_CHOOSING_POLICY = CapacityVolumeChoosingPolicy.class;
  // a lock to coordinate space reservation between multiple policies and threads
  private static final ReentrantLock LOCK = new ReentrantLock();

  private VolumeChoosingPolicyFactory() {
  }

  public static VolumeChoosingPolicy getPolicy(ConfigurationSource conf) {
    Class<? extends VolumeChoosingPolicy> policyClass = conf.getClass(
        HDDS_DATANODE_VOLUME_CHOOSING_POLICY,
        DEFAULT_VOLUME_CHOOSING_POLICY, VolumeChoosingPolicy.class);
    VolumeChoosingPolicy policy = ReflectionUtils.newInstance(policyClass, new Class<?>[] {ReentrantLock.class}, LOCK);
    return new FeatureSelector(conf, STORAGE_POLICY).<VolumeChoosingPolicy>select(STORAGE_POLICY, () -> policy,
        () -> new StorageTypeVolumeChoosingPolicy(policy, StorageType.parseStorageType(conf.getTrimmed(
            HDDS_DATANODE_DEFAULT_STORAGE_TYPE, HDDS_DATANODE_DEFAULT_STORAGE_TYPE_DEFAULT))));
  }

  /**
   * Returns the shared lock used for volume space reservation.
   */
  public static ReentrantLock getVolumeSpaceReservationLock() {
    return LOCK;
  }
}
