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

package org.apache.hadoop.ozone.container.diskbalancer.policy;

import static java.util.concurrent.TimeUnit.HOURS;
import static org.apache.hadoop.ozone.container.diskbalancer.DiskBalancerVolumeCalculation.computeUtilization;
import static org.apache.hadoop.ozone.container.diskbalancer.DiskBalancerVolumeCalculation.getIdealUsage;
import static org.apache.hadoop.ozone.container.diskbalancer.DiskBalancerVolumeCalculation.newVolumeFixedUsage;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.fs.SpaceUsageSource;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerDataProto.State;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.ozone.container.common.impl.ContainerData;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.volume.HddsVolume;
import org.apache.hadoop.ozone.container.common.volume.MutableVolumeSet;
import org.apache.hadoop.ozone.container.common.volume.StorageVolume;
import org.apache.hadoop.ozone.container.diskbalancer.DiskBalancerVolumeCalculation.VolumeFixedUsage;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tries source volumes in descending order of utilization. For each source, prefers the least utilized
 * destination that can accept a container, then the first container in scan order that fits.
 * Space is reserved only for the selected move, using the actual container size.
 *
 * Which container states may move is determined by {@code DiskBalancerConfiguration#getMovableContainerStates()}.
 */
public class DefaultContainerChoosingPolicy implements ContainerChoosingPolicy {
  public static final Logger LOG = LoggerFactory.getLogger(
      DefaultContainerChoosingPolicy.class);

  private static final ThreadLocal<Cache<HddsVolume, Iterator<Container<?>>>> CACHE =
      ThreadLocal.withInitial(
          () -> Caffeine.newBuilder().recordStats().expireAfterAccess(1, HOURS).build());

  private final ReentrantLock lock;

  public DefaultContainerChoosingPolicy(ReentrantLock globalLock) {
    this.lock = globalLock;
  }

  @Override
  public ContainerCandidate chooseVolumesAndContainer(OzoneContainer ozoneContainer,
      MutableVolumeSet volumeSet, Map<HddsVolume, Long> deltaMap, Set<ContainerID> inProgressContainerIDs,
      double thresholdPercentage, Set<State> movableContainerStates) {
    lock.lock();
    try {
      // Create truly immutable snapshot of volumes to ensure consistency
      final List<StorageVolume> allVolumes = volumeSet.getVolumesList();
      if (allVolumes.size() < 2) {
        return null; // Can't balance with less than 2 volumes.
      }

      // Calculate usages and sort in ascending order of utilization (once)
      // Use storage ID as secondary sort for deterministic ordering when utilizations are equal
      final List<VolumeFixedUsage> volumeUsages = allVolumes.stream()
          .map(v -> newVolumeFixedUsage(v, deltaMap))
          .filter(DefaultContainerChoosingPolicy::hasPositiveCapacity)
          .sorted(Comparator.comparingDouble(VolumeFixedUsage::getUtilization)
              .thenComparing(v -> v.getVolume().getStorageID()))
          .collect(Collectors.toList());
      if (volumeUsages.size() < 2) {
        return null;
      }

      // Calculate ideal usage and threshold range (once)
      final double idealUsage = getIdealUsage(volumeUsages);
      final double actualThreshold = thresholdPercentage / 100.0;
      final double lowerThreshold = idealUsage - actualThreshold;
      final double upperThreshold = idealUsage + actualThreshold;

      if (LOG.isDebugEnabled()) {
        logVolumeBalancingState(volumeUsages, idealUsage, thresholdPercentage,
            lowerThreshold, upperThreshold, deltaMap);
      }

      // Get highest and lowest utilization volumes
      final VolumeFixedUsage highestUsage = volumeUsages.get(volumeUsages.size() - 1);
      final VolumeFixedUsage lowestUsage = volumeUsages.get(0);

      // Only return null if highest is below upper threshold AND lowest is above lower threshold
      if (highestUsage.getUtilization() < upperThreshold &&
          lowestUsage.getUtilization() > lowerThreshold) {
        return null;
      }

      // All fallback sources are at or above the upper threshold, so the same destinations apply to every source.
      List<VolumeFixedUsage> destinations = new ArrayList<>();
      for (VolumeFixedUsage dst : volumeUsages) {
        if (dst.getUtilization() >= upperThreshold || dst.getUtilization() >= highestUsage.getUtilization()) {
          break;
        }
        if (dst.computeUsableSpace() > 0) {
          destinations.add(dst);
        }
      }
      if (destinations.isEmpty()) {
        return null;
      }

      for (int sourceIndex = volumeUsages.size() - 1; sourceIndex > 0; sourceIndex--) {
        final VolumeFixedUsage srcUsage = volumeUsages.get(sourceIndex);
        // The highest volume may still need to fill an underutilized destination.
        // Only try overutilized fallback sources, so balanced volumes are not drained.
        if (sourceIndex < volumeUsages.size() - 1 && srcUsage.getUtilization() < upperThreshold) {
          break;
        }
        final HddsVolume src = srcUsage.getVolume();

        List<VolumeFixedUsage> remaining = destinations;
        Iterator<Container<?>> cached = CACHE.get().getIfPresent(src);
        if (cached != null) {
          // Resume for the first destination. Earlier containers may still fit the other destinations.
          ContainerCandidate candidate = chooseContainer(ozoneContainer, srcUsage, cached, destinations.subList(0, 1),
              inProgressContainerIDs, upperThreshold, movableContainerStates);
          if (candidate != null) {
            return candidate;
          }
          remaining = destinations.subList(1, destinations.size());
        }
        if (!remaining.isEmpty()) {
          Iterator<Container<?>> containers = ozoneContainer.getController().getContainers(src);
          ContainerCandidate candidate = chooseContainer(ozoneContainer, srcUsage, containers, remaining,
              inProgressContainerIDs, upperThreshold, movableContainerStates);
          if (candidate != null) {
            return candidate;
          }
        }
      }
      LOG.debug("Failed to find appropriate destination volume and container.");
      return null;
    } finally {
      lock.unlock();
    }
  }

  private static boolean hasPositiveCapacity(VolumeFixedUsage volumeUsage) {
    long capacity = volumeUsage.getUsage().getCapacity();
    if (capacity > 0) {
      return true;
    }
    LOG.debug("Skipping volume {} for disk balancing because capacity is {}",
        volumeUsage.getVolume(), capacity);
    return false;
  }

  /**
   * Scan the source once, keeping the first container that fits the least utilized destination.
   */
  private ContainerCandidate chooseContainer(OzoneContainer ozoneContainer, VolumeFixedUsage srcUsage,
      Iterator<Container<?>> itr, List<VolumeFixedUsage> destinations, Set<ContainerID> inProgressContainerIDs,
      double upperThreshold, Set<State> movableContainerStates) {
    HddsVolume src = srcUsage.getVolume();
    ContainerData bestContainer = null;
    // Prefer the least utilized destination, even if a later container is the first one that fits there.
    // Stop as soon as we find a match for the first destination.
    int bestDestinationIndex = destinations.size();
    while (bestDestinationIndex > 0 && itr.hasNext()) {
      ContainerData containerData = itr.next().getContainerData();
      long containerId = containerData.getContainerID();

      if (ozoneContainer.getContainerSet().getContainer(containerId) == null) {
        if (LOG.isDebugEnabled()) {
          LOG.debug("Skipping container {} from volume {}: not in container set "
                  + "(removed after iterator was cached)",
              containerId, src.getStorageDir().getPath());
        }
        continue;
      }

      if (inProgressContainerIDs.contains(ContainerID.valueOf(containerId))) {
        if (LOG.isDebugEnabled()) {
          LOG.debug("Skipping container {} from volume {}: disk balancer move already in progress",
              containerId, src.getStorageDir().getPath());
        }
        continue;
      }

      long containerSize = containerData.getBytesUsed();
      if (containerSize <= 0) {
        if (LOG.isDebugEnabled()) {
          LOG.debug("Skipping container {} from volume {}: bytes used is {}",
              containerId, src.getStorageDir().getPath(), containerData.getBytesUsed());
        }
        continue;
      }

      if (!movableContainerStates.contains(containerData.getState())) {
        if (LOG.isDebugEnabled()) {
          LOG.debug("Skipping container {} from volume {}: state is {}. Allowed container states: {}",
              containerId, src.getStorageDir().getPath(), containerData.getState(), movableContainerStates);
        }
        continue;
      }

      // Only a higher-priority destination can improve the current match.
      for (int i = 0; i < bestDestinationIndex; i++) {
        if (fits(containerData, containerSize, destinations.get(i), upperThreshold)) {
          bestContainer = containerData;
          bestDestinationIndex = i;
          break;
        }
      }
    }

    if (bestDestinationIndex == 0) {
      CACHE.get().put(src, itr);
    } else {
      CACHE.get().invalidate(src);
    }
    if (bestContainer == null) {
      return null;
    }

    VolumeFixedUsage dstUsage = destinations.get(bestDestinationIndex);
    HddsVolume dst = dstUsage.getVolume();
    dst.incCommittedBytes(bestContainer.getBytesUsed());
    LOG.debug("Chosen volume pair for disk balancing: source={} (utilization={}), destination={} (utilization={})",
        src.getStorageDir().getPath(), srcUsage.getUtilization(),
        dst.getStorageDir().getPath(), dstUsage.getUtilization());
    return new ContainerCandidate(bestContainer, src, dst);
  }

  private static boolean fits(ContainerData container, long containerSize, VolumeFixedUsage dstUsage,
      double upperThreshold) {
    HddsVolume src = container.getVolume();
    HddsVolume dst = dstUsage.getVolume();
    long containerId = container.getContainerID();
    long usableSpace = dstUsage.computeUsableSpace();
    if (containerSize >= usableSpace) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("Skipping container {} ({}B) from volume {}: exceeds destination {} "
                + "usable space {}B", containerId, containerSize, src.getStorageDir().getPath(),
            dst.getStorageDir().getPath(), usableSpace);
      }
      return false;
    }

    double newUtilization = computeUtilization(dstUsage.getUsage(), dst.getCommittedBytes(), containerSize);
    if (newUtilization >= upperThreshold) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("Skipping container {} ({}B) from volume {}: moving to {} would "
                + "result in utilization {} exceeding upper threshold {}",
            containerId, containerSize, src.getStorageDir().getPath(), dst.getStorageDir().getPath(),
            newUtilization, upperThreshold);
      }
      return false;
    }

    return true;
  }

  /**
   * Logs all volume information for disk balancing investigation.
   */
  private void logVolumeBalancingState(List<VolumeFixedUsage> volumeUsages,
      double idealUsage, double thresholdPercentage, double lowerThreshold,
      double upperThreshold, Map<HddsVolume, Long> deltaMap) {
    LOG.debug("Disk balancing state - idealUsage={}, thresholdPercentage={}%, "
            + "thresholdRange=({}, {})",
        String.format("%.10f", idealUsage), thresholdPercentage,
        String.format("%.10f", lowerThreshold), String.format("%.10f", upperThreshold));
    for (int i = 0; i < volumeUsages.size(); i++) {
      VolumeFixedUsage vfu = volumeUsages.get(i);
      HddsVolume vol = vfu.getVolume();
      SpaceUsageSource.Fixed usage = vfu.getUsage();
      long usableSpace = vfu.computeUsableSpace();
      LOG.debug("Volume[{}] - disk={}, utilization={}, capacity={}, "
              + "effectiveUsed={}, available={}, usableSpace={}, committedBytes={}, delta={}",
          i, vol.getStorageDir().getPath(), String.format("%.10f", vfu.getUtilization()),
          usage.getCapacity(), vfu.getEffectiveUsed(), usage.getAvailable(),
          usableSpace, vol.getCommittedBytes(), deltaMap.getOrDefault(vol, 0L));
    }
  }
}
