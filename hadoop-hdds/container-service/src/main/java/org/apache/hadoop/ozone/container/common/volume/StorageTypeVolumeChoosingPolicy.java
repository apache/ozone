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

import jakarta.annotation.Nullable;
import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.ozone.container.common.interfaces.VolumeChoosingPolicy;

/**
 * Volume choosing policy used when storage policy is enabled. It offers only the volumes of the requested
 * storage type, or of the datanode's default storage type when none is requested, to the configured policy,
 * and records the chosen volume's storage type on the new container.
 */
public class StorageTypeVolumeChoosingPolicy implements VolumeChoosingPolicy {

  private final VolumeChoosingPolicy delegate;
  private final StorageType defaultStorageType;

  public StorageTypeVolumeChoosingPolicy(VolumeChoosingPolicy delegate, @Nullable StorageType defaultStorageType) {
    this.delegate = Objects.requireNonNull(delegate, "delegate == null");
    this.defaultStorageType = defaultStorageType;
  }

  @Override
  public HddsVolume chooseVolume(List<HddsVolume> volumes, long maxContainerSize) throws IOException {
    return chooseVolume(volumes, maxContainerSize, null);
  }

  @Override
  public HddsVolume chooseVolume(List<HddsVolume> volumes, long maxContainerSize,
      @Nullable StorageType storageType) throws IOException {
    final StorageType requiredType = storageType != null ? storageType : defaultStorageType;
    List<HddsVolume> candidates = volumes;
    if (requiredType != null) {
      candidates = volumes.stream()
          .filter(volume -> volume.getStorageType() == requiredType)
          .collect(Collectors.toList());
    }
    return delegate.chooseVolume(candidates, maxContainerSize);
  }

  @Override
  public StorageType getStorageTypeToRecord(HddsVolume volume) {
    return volume.getStorageType();
  }

  public VolumeChoosingPolicy getDelegate() {
    return delegate;
  }
}
