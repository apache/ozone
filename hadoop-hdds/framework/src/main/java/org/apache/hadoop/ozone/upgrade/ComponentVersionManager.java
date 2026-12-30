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

package org.apache.hadoop.ozone.upgrade;

import static org.apache.hadoop.ozone.upgrade.UpgradeException.ResultCodes.APPARENT_VERSION_UPDATE_FAILED;

import com.google.common.annotations.VisibleForTesting;
import java.io.Closeable;
import java.io.IOException;
import java.util.Iterator;
import java.util.NoSuchElementException;
import org.apache.hadoop.hdds.ComponentVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tracks information about the apparent version, software version, and finalization status of a component.
 *
 * Software version: The {@link ComponentVersion} of the code that is currently running.
 *    This is always the highest component version within the code and does not change while the process is running.
 *
 * Apparent version: The {@link ComponentVersion} the software is acting as, which is persisted to the disk.
 *    The apparent version determines the API that is exposed by the component and the format it uses to persist data.
 *    Using an apparent version less than software version allows us to support rolling upgrades and downgrades.
 *
 * Pre-finalized: State a component enters when the apparent version on disk is less than the software version.
 *    At this time all other machines may or may not be running the new bits, new features are blocked, and downgrade
 *    is allowed.
 *
 * Finalized: State a component enters when the apparent version is equal to the software version.
 *    A component transitions from pre-finalized to finalized when it receives a finalize command from the
 *    admin. At this time all machines are running the new bits, and even though this component is finalized,
 *    different types of components may not be. Downgrade is not allowed after this point.
 *
 * Finalization is serialized within this class rather than relying on callers (for example Ratis) to never invoke it
 * concurrently. A caller that waits for another finalization to complete sees the versions it finalized as already
 * finalized and does not finalize them again.
 */
public abstract class ComponentVersionManager implements Closeable {
  // Apparent version may be updated during the finalization process.
  private volatile ComponentVersion apparentVersion;
  // Software version will never change.
  private final ComponentVersion softwareVersion;
  private final ComponentVersionManagerMetrics metrics;

  private static final Logger LOG = LoggerFactory.getLogger(ComponentVersionManager.class);

  protected ComponentVersionManager(ComponentVersion apparentVersion,
      ComponentVersion softwareVersion) {
    this.apparentVersion = apparentVersion;
    this.softwareVersion = softwareVersion;

    LOG.info("Initializing version manager with apparent version {} and software version {}",
        apparentVersion, softwareVersion);
    this.metrics = ComponentVersionManagerMetrics.create(this);
  }

  public ComponentVersion getApparentVersion() {
    return apparentVersion;
  }

  public ComponentVersion getSoftwareVersion() {
    return softwareVersion;
  }

  public boolean isAllowed(ComponentVersion version) {
    return version.isSupportedBy(apparentVersion);
  }

  public boolean needsFinalization() {
    return !apparentVersion.equals(softwareVersion);
  }

  /**
   * Returns the apparent version currently persisted in storage.
   */
  @VisibleForTesting
  public abstract int getPersistedApparentVersion();

  public void finalizeUpgrade() throws UpgradeException {
    finalizeUpgrade(softwareVersion);
  }

  /**
   * Finalizes each version after the current apparent version, up to and including {@code targetVersion}. Does nothing
   * if {@code targetVersion} is already finalized.
   *
   * @param targetVersion The last version to finalize. Must be supported by the software version.
   */
  public final synchronized void finalizeUpgrade(ComponentVersion targetVersion) throws UpgradeException {
    if (!targetVersion.isSupportedBy(softwareVersion)) {
      throw new IllegalArgumentException("Cannot finalize to version " + targetVersion
          + " which is newer than software version " + softwareVersion + ".");
    }
    ComponentVersion prevVersion = apparentVersion;
    for (ComponentVersion newVersion : getUnfinalizedVersions(targetVersion)) {
      validateForFinalization(newVersion);
      runUpgradeAction(newVersion);
      persistApparentVersion(newVersion, prevVersion);
      prevVersion = newVersion;

      LOG.info("Version {} has been finalized.", newVersion);
    }
  }

  /**
   * Returns the version that the server should advertise to the client for new client/oldserver compatibility.
   * If ZDU is finalized, we can use the same apparent version for both client and disk compatibility.
   * If the server is not yet finalized for ZDU, we must continue to use the separate component version system for
   * clients and layout feature versioning system for internal apparent version.
   */
  public abstract ComponentVersion getVersionForClient();

  /**
   * @return An Iterable of all versions after the current apparent version, up to and including
   *    {@code targetVersion}, which still need to be finalized. If {@code targetVersion} is already finalized, the
   *    Iterable will be empty.
   */
  private Iterable<ComponentVersion> getUnfinalizedVersions(ComponentVersion targetVersion) {
    return () -> new Iterator<ComponentVersion>() {
      private ComponentVersion currentVersion = apparentVersion;

      @Override
      public boolean hasNext() {
        ComponentVersion nextVersion = currentVersion.nextVersion();
        return nextVersion != null && nextVersion.isSupportedBy(targetVersion);
      }

      @Override
      public ComponentVersion next() {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        currentVersion = currentVersion.nextVersion();
        return currentVersion;
      }
    };
  }

  /**
   * Validates that the provided version is valid to finalize to, and if so, updates the in-memory apparent version to
   * this version. Also logs corresponding messages about finalization status.
   *
   * @param newApparentVersion The version to mark as finalized.
   */
  private void validateForFinalization(ComponentVersion newApparentVersion) {
    String versionMsg = "Software version: " + softwareVersion
        + ", apparent version: " + apparentVersion
        + ", provided version: " + newApparentVersion
        + ".";

    if (newApparentVersion.isSupportedBy(apparentVersion)) {
      LOG.info("Finalize attempt on a version which has already been finalized. {} This can happen when " +
          "Raft Log is replayed during service restart.", versionMsg);
    } else {
      ComponentVersion nextVersion = apparentVersion.nextVersion();
      if (nextVersion == null) {
        throw new IllegalArgumentException("Attempt to finalize when no future versions exist." + versionMsg);
      } else if (newApparentVersion != nextVersion) {
        throw new IllegalArgumentException(
            "Finalize attempt on a version that is not the next feature to be finalized. " + versionMsg);
      }
    }
  }

  private void persistApparentVersion(ComponentVersion newVersion, ComponentVersion prevVersion)
      throws UpgradeException {
    try {
      persistApparentVersion(newVersion);
    } catch (IOException e) {
      if (prevVersion != null) {
        try {
          persistApparentVersion(prevVersion);
        } catch (IOException rollbackFailure) {
          LOG.warn("Failed to roll back apparent version to {} after persist failure.", prevVersion,
              rollbackFailure);
        }
      }
      logAndThrow(e, "Updating version in the VERSION file from " + prevVersion + " to " + newVersion +
          " failed.", APPARENT_VERSION_UPDATE_FAILED);
    }
    apparentVersion = newVersion;
  }

  protected abstract void persistApparentVersion(ComponentVersion newVersion) throws IOException;

  protected void logAndThrow(Exception e, String msg, UpgradeException.ResultCodes resultCode) throws UpgradeException {
    LOG.error(msg, e);
    throw new UpgradeException(msg, e, resultCode);
  }

  protected abstract void runUpgradeAction(ComponentVersion componentVersion) throws UpgradeException;

  @Override
  public void close() {
    metrics.unRegister();
  }
}
