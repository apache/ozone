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

package org.apache.hadoop.ozone.container.common.impl;

import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Result.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.STORAGE_POLICY;

import java.io.IOException;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.StorageTypeUtils;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.conf.FeatureSelector;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.CreateContainerRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Result;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.WriteChunkRequestProto;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;

/**
 * Storage type handling on the datanode write path, selected once at startup by
 * {@code ozone.storage.policy.enabled}. When storage policy is disabled, requests are handled as before
 * storage policy support: requested storage types are ignored and no storage type check is made.
 */
public enum ContainerStorageTypeChecks {
  DISABLED {
    @Override
    public StorageType getRequestedStorageType(CreateContainerRequestProto request) {
      return null;
    }

    @Override
    public void validateRequest(ContainerCommandRequestProto request) {
    }

    @Override
    public void verifyBlock(ContainerData containerData, BlockID blockID) {
    }

    @Override
    public void verifyWriteChunk(WriteChunkRequestProto writeChunk, ContainerData containerData, BlockID blockID) {
    }

    @Override
    public boolean isIgnorableFailure(Result result) {
      return false;
    }
  },

  ENABLED {
    @Override
    public StorageType getRequestedStorageType(CreateContainerRequestProto request)
        throws StorageContainerException {
      if (!request.hasStorageTypeID()) {
        return null;
      }
      try {
        return StorageTypeUtils.getStorageTypeFromID(request.getStorageTypeID());
      } catch (IllegalArgumentException ex) {
        throw new StorageContainerException(ex.getMessage(), ex, INVALID_ARGUMENT);
      }
    }

    @Override
    public void validateRequest(ContainerCommandRequestProto request) throws StorageContainerException {
      try {
        HddsUtils.getBlockID(request);
      } catch (IllegalArgumentException e) {
        throw new StorageContainerException(e.getMessage(), e, INVALID_ARGUMENT);
      }
    }

    @Override
    public void verifyBlock(ContainerData containerData, BlockID blockID) throws StorageContainerException {
      BlockUtils.verifyStorageType(containerData, blockID);
    }

    @Override
    public void verifyWriteChunk(WriteChunkRequestProto writeChunk, ContainerData containerData, BlockID blockID)
        throws IOException {
      if (!writeChunk.hasBlock()) {
        return;
      }
      final BlockData blockData;
      try {
        blockData = BlockData.getFromProtoBuf(writeChunk.getBlock().getBlockData());
      } catch (IllegalArgumentException ex) {
        throw new StorageContainerException(ex.getMessage(), ex, INVALID_ARGUMENT);
      }
      BlockUtils.verifyStorageType(containerData, blockData.getBlockID());
      if (!blockID.getContainerBlockID().equals(blockData.getBlockID().getContainerBlockID())) {
        throw new StorageContainerException("WriteChunk and PutBlock have different block IDs", INVALID_ARGUMENT);
      }
    }

    @Override
    public boolean isIgnorableFailure(Result result) {
      return result == INVALID_ARGUMENT;
    }
  };

  /** Returns the checks selected by {@code ozone.storage.policy.enabled} in the given configuration. */
  public static ContainerStorageTypeChecks select(ConfigurationSource conf) {
    return new FeatureSelector(conf, STORAGE_POLICY).select(STORAGE_POLICY, () -> DISABLED, () -> ENABLED);
  }

  /** Returns the storage type a create container request asks for, or {@code null} for none. */
  public abstract StorageType getRequestedStorageType(CreateContainerRequestProto request)
      throws StorageContainerException;

  /** Rejects a request whose block ID cannot be parsed, before it is dispatched. */
  public abstract void validateRequest(ContainerCommandRequestProto request) throws StorageContainerException;

  /** Rejects a block whose storage type differs from its container's. */
  public abstract void verifyBlock(ContainerData containerData, BlockID blockID) throws StorageContainerException;

  /** Rejects a write chunk whose embedded put block has another storage type or block ID. */
  public abstract void verifyWriteChunk(WriteChunkRequestProto writeChunk, ContainerData containerData,
      BlockID blockID) throws IOException;

  /**
   * Returns whether a failed request can be ignored without marking its container or the Ratis state machine
   * unhealthy, in addition to the failures that are always ignored.
   */
  public abstract boolean isIgnorableFailure(Result result);
}
