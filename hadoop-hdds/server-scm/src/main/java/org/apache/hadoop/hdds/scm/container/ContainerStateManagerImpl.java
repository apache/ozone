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

package org.apache.hadoop.hdds.scm.container;

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleEvent.CLEANUP;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleEvent.CLOSE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleEvent.DELETE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleEvent.FINALIZE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleEvent.FORCE_CLOSE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleEvent.QUASI_CLOSE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.CLOSED;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.CLOSING;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.DELETED;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.DELETING;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.OPEN;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.QUASI_CLOSED;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_LOCK_STRIPE_SIZE;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_LOCK_STRIPE_SIZE_DEFAULT;

import com.google.common.util.concurrent.Striped;
import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.StorageUnit;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ContainerInfoProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleEvent;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.container.common.helpers.InvalidContainerStateException;
import org.apache.hadoop.hdds.scm.container.replication.ContainerReplicaPendingOps;
import org.apache.hadoop.hdds.scm.container.states.ContainerState;
import org.apache.hadoop.hdds.scm.container.states.ContainerStateMap;
import org.apache.hadoop.hdds.scm.ha.ExecutionUtil;
import org.apache.hadoop.hdds.scm.ha.SCMRatisServer;
import org.apache.hadoop.hdds.scm.ha.invoker.ContainerStateManagerInvoker;
import org.apache.hadoop.hdds.scm.metadata.DBTransactionBuffer;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.scm.pipeline.PipelineManager;
import org.apache.hadoop.hdds.scm.pipeline.PipelineNotFoundException;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.TableIterator;
import org.apache.hadoop.ozone.common.statemachine.InvalidStateTransitionException;
import org.apache.hadoop.ozone.common.statemachine.StateMachine;
import org.apache.ratis.util.AutoCloseableLock;
import org.apache.ratis.util.function.CheckedConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default implementation of ContainerStateManager. This implementation
 * holds the Container States in-memory which is backed by a persistent store.
 * The persistent store is always kept in sync with the in-memory state changes.
 *
 * This class is NOT thread safe. All the calls are idempotent.
 */
public final class ContainerStateManagerImpl
    implements ContainerStateManager {

  private final Striped<ReadWriteLock> stripedLock;

  /**
   * Logger instance of ContainerStateManagerImpl.
   */
  private static final Logger LOG = LoggerFactory.getLogger(
      ContainerStateManagerImpl.class);

  /** 
   * The most containers {@link #getContainerIDs} looks at during one hold of the read lock. 
   */
  private static final int MAX_SCANNED_PER_LOCK = 100_000;

  /**
   * Configured container size.
   */
  private final long containerSize;

  /**
   * In-memory representation of Container States.
   */
  private ContainerStateMap containers;

  /**
   * Persistent store for Container States.
   */
  private Table<ContainerID, ContainerInfo> containerStore;

  private final DBTransactionBuffer transactionBuffer;

  /**
   * PipelineManager instance.
   */
  private final PipelineManager pipelineManager;

  /**
   * Container lifecycle state machine.
   */
  private final StateMachine<LifeCycleState, LifeCycleEvent> stateMachine;

  /**
   * Pending Ops table used by Replication Manager to track pending moves. As
   * replicas are added or removed, we make a call to the pendingOps object to
   * mark the pending operations as completed.
   */
  private final ContainerReplicaPendingOps containerReplicaPendingOps;

  /**
   * We use the containers in round-robin fashion for operations like block
   * allocation. This map is used for remembering the last used container.
   */
  private ConcurrentHashMap<ContainerState, ContainerID> lastUsedMap;

  private final Map<LifeCycleEvent, CheckedConsumer<ContainerInfo, IOException>>
      containerStateChangeActions;

  // Protect containers and containerStore against the potential
  // contentions between RaftServer and ContainerManager.
  private final ReadWriteLock lock = new ReentrantReadWriteLock(true);

  /**
   * constructs ContainerStateManagerImpl instance and loads the containers
   * form the persistent storage.
   *
   * @param conf the Configuration
   * @param pipelineManager the {@link PipelineManager} instance
   * @param containerStore the persistent storage
   * @throws IOException in case of error while loading the containers
   */
  private ContainerStateManagerImpl(final Configuration conf,
      final PipelineManager pipelineManager,
      final Table<ContainerID, ContainerInfo> containerStore,
      final DBTransactionBuffer buffer,
      final ContainerReplicaPendingOps pendingOps) throws IOException {
    this.pipelineManager = pipelineManager;
    this.containerStore = containerStore;
    this.stateMachine = newStateMachine();
    this.containerSize = getConfiguredContainerSize(conf);
    this.lastUsedMap = new ConcurrentHashMap<>();
    this.containerStateChangeActions = getContainerStateChangeActions();
    this.transactionBuffer = buffer;
    this.stripedLock = Striped.readWriteLock(conf.getInt(
        OZONE_SCM_CONTAINER_LOCK_STRIPE_SIZE,
        OZONE_SCM_CONTAINER_LOCK_STRIPE_SIZE_DEFAULT));
    this.containerReplicaPendingOps = pendingOps;
    this.containers = loadContainers(containerStore);
  }

  /**
   * Creates and initializes a new Container Lifecycle StateMachine.
   *
   * @return the Container Lifecycle StateMachine
   */
  private StateMachine<LifeCycleState, LifeCycleEvent> newStateMachine() {

    final Set<LifeCycleState> finalStates = new HashSet<>();

    // These are the steady states of a container.
    finalStates.add(CLOSED);
    finalStates.add(DELETED);

    final StateMachine<LifeCycleState, LifeCycleEvent> containerLifecycleSM =
        new StateMachine<>(OPEN, finalStates);

    containerLifecycleSM.addTransition(OPEN, CLOSING, FINALIZE);
    containerLifecycleSM.addTransition(CLOSING, QUASI_CLOSED, QUASI_CLOSE);
    containerLifecycleSM.addTransition(CLOSING, CLOSED, CLOSE);
    containerLifecycleSM.addTransition(QUASI_CLOSED, CLOSED, FORCE_CLOSE);
    containerLifecycleSM.addTransition(QUASI_CLOSED, DELETING, DELETE);
    containerLifecycleSM.addTransition(CLOSED, DELETING, DELETE);
    containerLifecycleSM.addTransition(DELETING, DELETED, CLEANUP);

    /* The following set of transitions are to make state machine
     * transition idempotent.
     */
    makeStateTransitionIdempotent(containerLifecycleSM, FINALIZE,
        CLOSING, QUASI_CLOSED, CLOSED, DELETING, DELETED);
    makeStateTransitionIdempotent(containerLifecycleSM, QUASI_CLOSE,
        QUASI_CLOSED, CLOSED, DELETING, DELETED);
    makeStateTransitionIdempotent(containerLifecycleSM, CLOSE,
        CLOSED, DELETING, DELETED);
    makeStateTransitionIdempotent(containerLifecycleSM, FORCE_CLOSE,
        CLOSED, DELETING, DELETED);
    makeStateTransitionIdempotent(containerLifecycleSM, DELETE,
        DELETING, DELETED);
    makeStateTransitionIdempotent(containerLifecycleSM, CLEANUP, DELETED);

    return containerLifecycleSM;
  }

  private void makeStateTransitionIdempotent(
      final StateMachine<LifeCycleState, LifeCycleEvent> sm,
      final LifeCycleEvent event, final LifeCycleState... states) {
    for (LifeCycleState state : states) {
      sm.addTransition(state, state, event);
    }
  }

  /**
   * Returns the configured container size.
   *
   * @return the max size of container
   */
  private long getConfiguredContainerSize(final Configuration conf) {
    return (long) conf.getStorageSize(
        ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE,
        ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE_DEFAULT,
        StorageUnit.BYTES);
  }

  /**
   * Loads the containers from the given container store into a new map.
   *
   * @return the loaded containers
   * @throws IOException in case of error while loading the containers
   */
  private ContainerStateMap loadContainers(Table<ContainerID, ContainerInfo> store) throws IOException {
    final ContainerStateMap map = new ContainerStateMap();
    try (TableIterator<ContainerID, ContainerInfo> iterator = store.valueIterator()) {

      while (iterator.hasNext()) {
        final ContainerInfo container = iterator.next();
        Objects.requireNonNull(container, "container == null");
        map.addContainer(container);
        if (container.getState() == LifeCycleState.OPEN) {
          if (container.getPipelineID() == null) {
            // This can happen in Recon when SCM returns an OPEN container after
            // its pipeline metadata has already been cleaned up. Keep the
            // container record, but skip pipeline registration because there is
            // no pipeline ID to look up.
            LOG.warn("Found container {} which is in OPEN state without a "
                + "pipeline ID. Skipping pipeline registration during SCM "
                + "start.", container);
            continue;
          }
          try {
            pipelineManager.addContainerToPipelineSCMStart(
                container.getPipelineID(), container.containerID());
          } catch (PipelineNotFoundException ex) {
            // We are ignoring this here. The container will be moved to
            // CLOSING state by ReplicationManager's OpenContainerHandler
            // For more info: HDDS-10231
            LOG.warn("Found container {} which is in OPEN state with " +
                "pipeline {} that does not exist.",
                container, container.getPipelineID());
          }
        }
      }
    }
    return map;
  }

  private Map<LifeCycleEvent, CheckedConsumer<ContainerInfo, IOException>>
      getContainerStateChangeActions() {
    final Map<LifeCycleEvent, CheckedConsumer<ContainerInfo, IOException>>
        actions = new EnumMap<>(LifeCycleEvent.class);
    actions.put(FINALIZE, info -> {
      if (info.getPipelineID() != null) {
        pipelineManager.removeContainerFromPipeline(
            info.getPipelineID(), info.containerID());
      }
    });
    return actions;
  }

  @Override
  public List<ContainerID> getContainerIDs(LifeCycleState state, SimplifiedContainerHealthStateForReporting healthState,
      ContainerID start, int count) {
    return getContainerIDs(state, healthState, start, count, MAX_SCANNED_PER_LOCK);
  }

  /**
   * Looks at no more than {@code maxScannedPerLock} containers per hold of the read lock, so that a scan over many
   * non-matching containers does not keep a waiting writer, and the readers queued behind it, blocked for its whole
   * length. The result is therefore not a snapshot: containers may be added or removed between two lock holds.
   */
  List<ContainerID> getContainerIDs(LifeCycleState state, SimplifiedContainerHealthStateForReporting healthState,
      ContainerID start, int count, int maxScannedPerLock) {
    final List<ContainerID> result = new ArrayList<>(Math.min(count, 1024));
    ContainerID next = start;
    do {
      try (AutoCloseableLock ignored = readLock()) {
        final ContainerStateMap.ScanResult scan =
            containers.getContainerIDs(state, healthState, next, count - result.size(), maxScannedPerLock);
        result.addAll(scan.getIds());
        next = scan.getNext();
      }
    } while (next != null && result.size() < count);
    return result;
  }

  @Override
  public List<ContainerInfo> getContainerInfos(ContainerID start, int count) {
    try (AutoCloseableLock ignored = readLock()) {
      return containers.getContainerInfos(start, count);
    }
  }

  @Override
  public List<ContainerInfo> getContainerInfos(LifeCycleState state, ContainerID start, int count) {
    try (AutoCloseableLock ignored = readLock()) {
      return containers.getContainerInfos(state, start, count);
    }
  }

  @Override
  public List<ContainerInfo> getContainerInfos(final LifeCycleState state) {
    try (AutoCloseableLock ignored = readLock()) {
      return containers.getContainerInfos(state);
    }
  }

  @Override
  public List<ContainerInfo> getContainerInfos(ReplicationType type) {
    try (AutoCloseableLock ignored = readLock()) {
      return containers.getContainerInfos(type);
    }
  }

  @Override
  public int getContainerCount(final LifeCycleState state) {
    try (AutoCloseableLock ignored = readLock()) {
      return containers.getContainerCount(state);
    }
  }

  @Override
  public ContainerInfo getContainer(final ContainerID id) {
    try (AutoCloseableLock ignored = readLock(id)) {
      return containers.getContainerInfo(id);
    }
  }

  @Override
  public void addContainer(final ContainerInfoProto containerInfo)
      throws IOException {

    // Change the exception thrown to PipelineNotFound and
    // ClosedPipelineException once ClosedPipelineException is introduced
    // in PipelineManager.

    Objects.requireNonNull(containerInfo, "containerInfo == null");
    final ContainerInfo container = ContainerInfo.fromProtobuf(containerInfo);
    final ContainerID containerID = container.containerID();
    final PipelineID pipelineID = container.getPipelineID();

    try (AutoCloseableLock ignoredGlobal = writeLock();
        AutoCloseableLock ignored = writeLock(containerID)) {
      if (!containers.contains(containerID)) {
        ExecutionUtil.create(() -> {
          transactionBuffer.addToBuffer(containerStore,
              containerID, container);
          containers.addContainer(container);
          if (pipelineID != null && pipelineManager.containsPipeline(pipelineID)) {
            pipelineManager.addContainerToPipeline(pipelineID, containerID);
          } else if (containerInfo.getState().
              equals(LifeCycleState.OPEN)) {
            if (pipelineID != null) {
              // The container names a pipeline, but that pipeline is not in
              // the pipeline manager. Preserve the existing failure path for
              // this inconsistent OPEN container state.
              throw new PipelineNotFoundException();
            }
            // There is no pipeline ID to look up or register. This can happen
            // on Recon sync paths when SCM returns an OPEN container after its
            // pipeline metadata has already been cleaned up. Keep the
            // container record so Recon does not miss it permanently, but skip
            // pipeline tracking until later reports/syncs advance the state.
            LOG.debug("Adding OPEN container {} without pipeline tracking "
                    + "because its pipeline ID is null.", containerID);
          }
          //recon may receive report of closed container,
          // no corresponding Pipeline can be synced for scm.
          // just only add the container.
        }).onException(() -> {
          containers.removeContainer(containerID);
          transactionBuffer.removeFromBuffer(containerStore, containerID);
        }).execute();
      }
    }
  }

  @Override
  public boolean contains(ContainerID id) {
    try (AutoCloseableLock ignored = readLock(id)) {
      return containers.contains(id);
    }
  }

  @Deprecated
  @Override
  public void updateContainerState(final HddsProtos.ContainerID containerID,
      final LifeCycleEvent event)
      throws IOException, InvalidStateTransitionException {
    // TODO: Remove the protobuf conversion after fixing ContainerStateMap.
    final ContainerID id = ContainerID.getFromProtobuf(containerID);

    try (AutoCloseableLock ignored = writeLock(id)) {
      if (containers.contains(id)) {
        final ContainerInfo oldInfo = containers.getContainerInfo(id);
        final LifeCycleState oldState = oldInfo.getState();
        final LifeCycleState newState = stateMachine.getNextState(
            oldInfo.getState(), event);
        if (newState.getNumber() > oldState.getNumber()) {
          ExecutionUtil.create(() -> {
            containers.updateState(id, oldState, newState);
            transactionBuffer.addToBuffer(containerStore, id,
                containers.getContainerInfo(id));
          }).onException(() -> {
            transactionBuffer.addToBuffer(containerStore, id, oldInfo);
            containers.updateState(id, newState, oldState);
          }).execute();
          containerStateChangeActions.getOrDefault(event, info -> { })
              .accept(oldInfo);
        }
      }
    }
  }

  @Override
  public void updateContainerStateWithSequenceId(final HddsProtos.ContainerID containerID,
                                                  final LifeCycleEvent event,
                                                  final Long sequenceId)
      throws IOException {
    // TODO: Remove the protobuf conversion after fixing ContainerStateMap.
    final ContainerID id = ContainerID.getFromProtobuf(containerID);

    try (AutoCloseableLock ignored = writeLock(id)) {
      if (containers.contains(id)) {
        final ContainerInfo containerInfo = containers.getContainerInfo(id);
        
        // Synchronize sequenceId first
        if (containerInfo.getSequenceId() < sequenceId) {
          containerInfo.updateSequenceId(sequenceId);
        } else if (containerInfo.getSequenceId() > sequenceId) {
          LOG.warn("Container sequenceId is {} greater than the leader container sequenceId {}",
              containerInfo.getSequenceId(), sequenceId);
        }

        final LifeCycleState oldState = containerInfo.getState();
        final LifeCycleState newState = stateMachine.getNextState(
            oldState, event);

        if (newState.getNumber() > oldState.getNumber()) {
          ExecutionUtil.create(() -> {
            containers.updateState(id, oldState, newState);
            transactionBuffer.addToBuffer(containerStore, id,
                containers.getContainerInfo(id));
          }).onException(() -> {
            containers.updateState(id, newState, oldState);
            ContainerInfo currentInfo = containers.getContainerInfo(id);
            transactionBuffer.addToBuffer(containerStore, id, currentInfo);

          }).execute();
          containerStateChangeActions.getOrDefault(event, info -> { })
              .accept(containerInfo);
        }
      }
    } catch (InvalidStateTransitionException e) {
      LOG.warn("Failed to updateContainerStateWithSequenceId for container {} at sequenceId {}, ignoring it.",
          id, sequenceId, e);
    }
  }

  @Override
  public void transitionDeletingOrDeletedToTargetState(HddsProtos.ContainerID containerID,
                                                       LifeCycleState targetState) throws IOException {
    if (targetState != CLOSED && targetState != QUASI_CLOSED) {
      throw new IllegalArgumentException("Target state must be CLOSED or QUASI_CLOSED, got: " + targetState);
    }

    final ContainerID id = ContainerID.getFromProtobuf(containerID);

    try (AutoCloseableLock ignored = writeLock(id)) {
      if (containers.contains(id)) {
        final ContainerInfo oldInfo = containers.getContainerInfo(id);
        final LifeCycleState oldState = oldInfo.getState();
        if (oldState != DELETING && oldState != DELETED) {
          throw new InvalidContainerStateException("Cannot transition container " + id + " from " + oldState +
                  " back to " + targetState + ". The container must be in the DELETING or DELETED state.");
        }
        ExecutionUtil.create(() -> {
          containers.updateState(id, oldState, targetState);
          transactionBuffer.addToBuffer(containerStore, id, containers.getContainerInfo(id));
        }).onException(() -> {
          transactionBuffer.addToBuffer(containerStore, id, oldInfo);
          containers.updateState(id, targetState, oldState);
        }).execute();
      }
    }
  }

  @Deprecated
  @Override
  public void transitionDeletingOrDeletedToClosedState(HddsProtos.ContainerID containerID) throws IOException {
    transitionDeletingOrDeletedToTargetState(containerID, CLOSED);
  }

  @Override
  public Set<ContainerReplica> getContainerReplicas(final ContainerID id) {
    try (AutoCloseableLock ignored = readLock(id)) {
      return containers.getContainerReplicas(id);
    }
  }

  @Override
  public void updateContainerReplica(final ContainerReplica replica) {
    final ContainerID id = replica.getContainerID();
    try (AutoCloseableLock ignored = writeLock(id)) {
      containers.updateContainerReplica(replica);
      // Clear any pending additions for this replica as we have now seen it.
      containerReplicaPendingOps.completeAddReplica(id,
          replica.getDatanodeDetails(), replica.getReplicaIndex());
    }
  }

  @Override
  public void removeContainerReplica(final ContainerReplica replica) {
    final ContainerID id = replica.getContainerID();
    try (AutoCloseableLock ignored = writeLock(id)) {
      containers.removeContainerReplica(id, replica.getDatanodeDetails().getID());
      // Remove any pending delete replication operations for the deleted
      // replica.
      containerReplicaPendingOps.completeDeleteReplica(id,
          replica.getDatanodeDetails(), replica.getReplicaIndex());
    }
  }

  @Override
  public ContainerInfo getMatchingContainer(final long size, String owner,
      PipelineID pipelineID, NavigableSet<ContainerID> containerIDs) {
    if (containerIDs.isEmpty()) {
      return null;
    }

    // Get the last used container and find container above the last used
    // container ID.
    final ContainerState key = new ContainerState(owner, pipelineID);
    final ContainerID lastID =
        lastUsedMap.getOrDefault(key, containerIDs.first());


    // There is a small issue here. The first time, we will skip the first
    // container. But in most cases it will not matter.
    NavigableSet<ContainerID> resultSet = containerIDs.tailSet(lastID, false);
    if (resultSet.isEmpty()) {
      resultSet = containerIDs;
    }
    ContainerInfo selectedContainer = findContainerWithSpace(size, resultSet);
    if (selectedContainer == null) {

      // If we did not find any space in the tailSet, we need to look for
      // space in the headset, we need to pass true to deal with the
      // situation that we have a lone container that has space. That is we
      // ignored the last used container under the assumption we can find
      // other containers with space, but if we have a single container that is
      // not true. Hence, we need to include the last used container as the
      // last element in the sorted set.

      resultSet = containerIDs.headSet(lastID, true);
      selectedContainer = findContainerWithSpace(size, resultSet);
    }

    // TODO: cleanup entries in lastUsedMap
    if (selectedContainer != null) {
      lastUsedMap.put(key, selectedContainer.containerID());
    }
    return selectedContainer;
  }

  private ContainerInfo findContainerWithSpace(final long size,
                                               final NavigableSet<ContainerID>
                                                   searchSet) {
      // Get the container with space to meet our request.
    for (ContainerID id : searchSet) {
      try (AutoCloseableLock ignored = readLock(id)) {
        final ContainerInfo containerInfo = containers.getContainerInfo(id);
        if (containerInfo.getUsedBytes() + size <= this.containerSize) {
          containerInfo.updateLastUsedTime();
          return containerInfo;
        }
      }
    }
    return null;
  }

  @Override
  public void removeContainer(final HddsProtos.ContainerID id)
      throws IOException {
    final ContainerID cid = ContainerID.getFromProtobuf(id);
    try (AutoCloseableLock ignoredGlobal = writeLock();
         AutoCloseableLock ignored = writeLock(cid)) {
      final ContainerInfo containerInfo = containers.getContainerInfo(cid);
      ExecutionUtil.create(() -> {
        transactionBuffer.removeFromBuffer(containerStore, cid);
        containers.removeContainer(cid);
      }).onException(() -> containerStore.put(cid, containerInfo)).execute();
    }
  }

  @Override
  public void reinitialize(
      Table<ContainerID, ContainerInfo> store) throws IOException {
    try (AutoCloseableLock ignored = writeLock()) {
      final ContainerStateMap newContainers = loadContainers(store);
      // Replica updates take only their stripe lock, so hold all of them while the map is replaced.
      final List<Lock> stripeLocks = writeLockAllStripes();
      try {
        // Replicas come from datanode reports and are not in the DB, so keep those of the containers still present.
        for (ContainerInfo info : newContainers.getContainerInfos(ContainerID.MIN, Integer.MAX_VALUE)) {
          final Set<ContainerReplica> replicas = containers.getContainerReplicas(info.containerID());
          if (replicas != null) {
            replicas.forEach(newContainers::updateContainerReplica);
          }
        }
        this.containerStore = store;
        this.containers = newContainers;
        this.lastUsedMap = new ConcurrentHashMap<>();
      } finally {
        stripeLocks.forEach(Lock::unlock);
      }
    }
  }

  @Override
  public void updateContainerInfo(HddsProtos.ContainerInfoProto updatedInfoProto)
      throws IOException {
    ContainerInfo updatedInfo = ContainerInfo.fromProtobuf(updatedInfoProto);
    ContainerID containerID = updatedInfo.containerID();
    
    try (AutoCloseableLock ignored = writeLock(containerID)) {
      final ContainerInfo currentInfo = containers.getContainerInfo(containerID);
      if (currentInfo == null) {
        throw new ContainerNotFoundException(containerID);
      }
      // Update suppressed flag
      currentInfo.setSuppressed(updatedInfo.isSuppressed());
      transactionBuffer.addToBuffer(containerStore, containerID, currentInfo);
      LOG.debug("Updated container info for container: {}, suppressed={}", containerID, currentInfo.isSuppressed());
    }
  }

  private AutoCloseableLock readLock() {
    return AutoCloseableLock.acquire(lock.readLock());
  }

  private AutoCloseableLock writeLock() {
    return AutoCloseableLock.acquire(lock.writeLock());
  }

  private AutoCloseableLock readLock(ContainerID id) {
    return AutoCloseableLock.acquire(stripedLock.get(id).readLock());
  }

  private AutoCloseableLock writeLock(ContainerID id) {
    return AutoCloseableLock.acquire(stripedLock.get(id).writeLock());
  }

  private List<Lock> writeLockAllStripes() {
    final List<Lock> locks = new ArrayList<>(stripedLock.size());
    for (int i = 0; i < stripedLock.size(); i++) {
      final Lock stripeLock = stripedLock.getAt(i).writeLock();
      stripeLock.lock();
      locks.add(stripeLock);
    }
    return locks;
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  /**
   * Builder for ContainerStateManager.
   */
  public static class Builder {
    private Configuration conf;
    private PipelineManager pipelineMgr;
    private SCMRatisServer scmRatisServer;
    private Table<ContainerID, ContainerInfo> table;
    private DBTransactionBuffer transactionBuffer;
    private ContainerReplicaPendingOps containerReplicaPendingOps;

    public Builder setSCMDBTransactionBuffer(DBTransactionBuffer buffer) {
      this.transactionBuffer = buffer;
      return this;
    }

    public Builder setConfiguration(final Configuration config) {
      conf = config;
      return this;
    }

    public Builder setPipelineManager(final PipelineManager pipelineManager) {
      pipelineMgr = pipelineManager;
      return this;
    }

    public Builder setRatisServer(final SCMRatisServer ratisServer) {
      scmRatisServer = ratisServer;
      return this;
    }

    public Builder setContainerStore(
        final Table<ContainerID, ContainerInfo> containerStore) {
      table = containerStore;
      return this;
    }

    public Builder setContainerReplicaPendingOps(
        final ContainerReplicaPendingOps pendingOps) {
      containerReplicaPendingOps = pendingOps;
      return this;
    }

    public ContainerStateManager build() throws IOException {
      Objects.requireNonNull(conf, "conf == null");
      Objects.requireNonNull(pipelineMgr, "pipelineMgr == null");
      Objects.requireNonNull(table, "table == null");

      final ContainerStateManager csm = new ContainerStateManagerImpl(
          conf, pipelineMgr, table, transactionBuffer,
          containerReplicaPendingOps);

      return scmRatisServer.getProxyHandler(new ContainerStateManagerInvoker(csm, scmRatisServer));
    }

  }
}
