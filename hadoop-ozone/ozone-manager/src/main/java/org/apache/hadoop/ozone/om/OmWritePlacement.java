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

package org.apache.hadoop.ozone.om;

import org.apache.hadoop.hdds.client.OzoneStoragePolicy;
import org.apache.hadoop.hdds.client.StoragePolicy;
import org.apache.hadoop.ozone.om.exceptions.OMException;

/** Resolves storage policy on the OM leader before a write request is replicated. */
public enum OmWritePlacement {
  ORDINARY {
    @Override
    public StoragePolicy resolve(StoragePolicy keyPolicy, StoragePolicy bucketPolicy) throws OMException {
      if (keyPolicy != null || bucketPolicy != null) {
        throw new OMException("Cannot allocate policy-bound RATIS data while ozone.storage.policy.enabled is false",
            OMException.ResultCodes.INVALID_REQUEST);
      }
      return null;
    }
  },
  STORAGE_POLICY {
    @Override
    public StoragePolicy resolve(StoragePolicy keyPolicy, StoragePolicy bucketPolicy) {
      if (keyPolicy != null) {
        return keyPolicy;
      }
      return bucketPolicy != null ? bucketPolicy : OzoneStoragePolicy.getDefaultPolicy();
    }
  };

  /** Returns the policy to persist and send to SCM, or null for an ordinary allocation. */
  public abstract StoragePolicy resolve(StoragePolicy keyPolicy, StoragePolicy bucketPolicy) throws OMException;
}
