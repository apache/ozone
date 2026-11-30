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

package org.apache.hadoop.hdds.scm.pipeline;

import static org.apache.hadoop.hdds.conf.StorageUnit.BYTES;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.apache.hadoop.hdds.scm.pipeline.Pipeline.PipelineState.CLOSED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.StorageTier;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.PipelineChoosePolicy;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.ContainerNotFoundException;
import org.apache.hadoop.hdds.scm.container.MockNodeManager;
import org.apache.hadoop.hdds.scm.container.common.helpers.ExcludeList;
import org.apache.hadoop.hdds.scm.ha.SCMHAManager;
import org.apache.hadoop.hdds.scm.ha.SCMHAManagerStub;
import org.apache.hadoop.hdds.scm.metadata.SCMDBDefinition;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.pipeline.WritableECContainerProvider.WritableECContainerProviderConfig;
import org.apache.hadoop.hdds.scm.pipeline.choose.algorithms.CapacityPipelineChoosePolicy;
import org.apache.hadoop.hdds.scm.pipeline.choose.algorithms.HealthyPipelineChoosePolicy;
import org.apache.hadoop.hdds.scm.pipeline.choose.algorithms.RandomPipelineChoosePolicy;
import org.apache.hadoop.hdds.utils.db.DBStore;
import org.apache.hadoop.hdds.utils.db.DBStoreBuilder;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests to validate the WritableECContainerProvider works correctly.
 */
public class TestWritableECContainerProvider {

  private static final String OWNER = "SCM";
  private PipelineManager pipelineManager;
  private final ContainerManager containerManager
      = mock(ContainerManager.class);

  private OzoneConfiguration conf;
  private DBStore dbStore;
  private SCMHAManager scmhaManager;
  private static MockNodeManager nodeManager;
  private WritableContainerProvider<ECReplicationConfig> provider;
  private ECReplicationConfig repConfig;

  private Map<ContainerID, ContainerInfo> containers;
  private WritableECContainerProviderConfig providerConf;

  public static Collection<PipelineChoosePolicy> policies() {
    Collection<PipelineChoosePolicy> policies = new ArrayList<>();
    // init nodeManager
    NodeSchemaManager.getInstance().init(new NodeSchema[]
        {ROOT_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
    NetworkTopologyImpl cluster =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    int count = 10;
    List<DatanodeDetails> datanodes = IntStream.range(0, count)
        .mapToObj(i -> MockDatanodeDetails.randomDatanodeDetails())
        .collect(Collectors.toList());
    nodeManager = new MockNodeManager(cluster, datanodes, false, count);

    policies.add(new RandomPipelineChoosePolicy());
    policies.add(new HealthyPipelineChoosePolicy());
    policies.add(new CapacityPipelineChoosePolicy().init(nodeManager));
    return policies;
  }

  @BeforeEach
  void setup(@TempDir File testDir) throws IOException {
    repConfig = new ECReplicationConfig(3, 2);
    conf = new OzoneConfiguration();

    providerConf = conf.getObject(WritableECContainerProviderConfig.class);

    containers = new HashMap<>();
    conf.set(HddsConfigKeys.OZONE_METADATA_DIRS, testDir.getAbsolutePath());
    dbStore = DBStoreBuilder.createDBStore(conf, SCMDBDefinition.get());
    scmhaManager = SCMHAManagerStub.getInstance(true);
    pipelineManager =
        new MockPipelineManager(dbStore, scmhaManager, nodeManager);

    // Like SCM, a new container takes the tier of the pipeline it is allocated in.
    stubContainerAllocation(Pipeline::getSupportedStorageTier);

    doAnswer(call ->
        containers.get((ContainerID)call.getArguments()[0]))
        .when(containerManager).getContainer(any(ContainerID.class));

  }

  /**
   * Makes the mocked ContainerManager create a container in the requested pipeline,
   * with the storage tier given by {@code containerTier}.
   */
  private void stubContainerAllocation(Function<Pipeline, StorageTier> containerTier) {
    doAnswer(call -> {
      Pipeline pipeline = (Pipeline)call.getArguments()[2];
      ContainerInfo container = createContainer(pipeline, repConfig, System.nanoTime(), containerTier.apply(pipeline));
      pipelineManager.addContainerToPipeline(pipeline.getId(), container.containerID());
      containers.put(container.containerID(), container);
      return container;
    }).when(containerManager).getMatchingContainer(anyLong(), anyString(), any(Pipeline.class), any(),
        any(StorageTier.class));
  }

  private WritableContainerProvider<ECReplicationConfig> createSubject(
      PipelineChoosePolicy policy) {
    return createSubject(pipelineManager, policy);
  }

  private WritableContainerProvider<ECReplicationConfig> createSubject(
      PipelineManager customPipelineManager, PipelineChoosePolicy policy) {
    return new WritableECContainerProvider(providerConf, getMaxContainerSize(),
        nodeManager, customPipelineManager, containerManager,
        policy);
  }

  @ParameterizedTest
  @MethodSource("policies")
  void testPipelinesCreatedBasedOnTotalDiskCount(PipelineChoosePolicy policy)
      throws IOException {
    provider = createSubject(policy);
    providerConf.setMinimumPipelines(1);
    nodeManager.setNumHealthyVolumes(20);

    int volumeCount = nodeManager.totalHealthyVolumeCount();
    int pipelineLimit = volumeCount / repConfig.getRequiredNodes();
    Set<ContainerInfo> allocated = assertDistinctContainers(pipelineLimit);
    assertReusesExisting(allocated, pipelineLimit);
  }

  @ParameterizedTest
  @MethodSource("policies")
  void testPipelinesCreatedBasedOnTotalDiskCountWithFactor(
      PipelineChoosePolicy policy) throws IOException {
    provider = createSubject(policy);
    double factor = 0.5;
    providerConf.setMinimumPipelines(1);
    providerConf.setPipelinePerVolumeFactor(factor);
    nodeManager.setNumHealthyVolumes(20);

    int volumeCount = nodeManager.totalHealthyVolumeCount();
    int pipelineLimit = (int) (factor * volumeCount / repConfig.getRequiredNodes());
    Set<ContainerInfo> allocated = assertDistinctContainers(pipelineLimit);
    assertReusesExisting(allocated, pipelineLimit);
  }

  /**
   * The limit of a tier counts only the healthy volumes of that tier. Each datanode has 10 healthy volumes, but only
   * 5 of them are SSD, so the SSD limit is half of the DISK limit.
   */
  @ParameterizedTest
  @MethodSource("policies")
  void testPipelineLimitCountsOnlyVolumesOfRequestedTier(PipelineChoosePolicy policy) throws IOException {
    provider = createSubject(policy);
    providerConf.setMinimumPipelines(1);
    nodeManager.setNumHealthyVolumes(10);
    nodeManager.setNumHealthyVolumes(StorageType.SSD, 5);

    int ssdLimit = nodeManager.totalHealthyVolumeCount(StorageType.SSD) / repConfig.getRequiredNodes();
    int diskLimit = nodeManager.totalHealthyVolumeCount(StorageType.DISK) / repConfig.getRequiredNodes();
    assertThat(ssdLimit).isLessThan(diskLimit);

    Set<ContainerInfo> ssd = assertDistinctContainers(ssdLimit, StorageTier.SSD);
    assertReusesExisting(ssd, ssdLimit, StorageTier.SSD);
    Set<ContainerInfo> disk = assertDistinctContainers(diskLimit, StorageTier.DISK);
    assertReusesExisting(disk, diskLimit, StorageTier.DISK);
  }

  @ParameterizedTest
  @MethodSource("policies")
  void testPipelinesCreatedUpToMinLimitAndRandomPipelineReturned(
      PipelineChoosePolicy policy) throws IOException {
    provider = createSubject(policy);
    int minimumPipelines = providerConf.getMinimumPipelines();
    Set<ContainerInfo> allocated = assertDistinctContainers(minimumPipelines);
    assertReusesExisting(allocated, minimumPipelines);
  }

  private Set<ContainerInfo> assertDistinctContainers(int n)
      throws IOException {
    return assertDistinctContainers(n, StorageTier.getDefaultTier());
  }

  private Set<ContainerInfo> assertDistinctContainers(int n, StorageTier storageTier)
      throws IOException {
    Set<ContainerInfo> allocatedContainers = new HashSet<>();
    for (int i = 0; i < n; i++) {
      ContainerInfo container =
          provider.getContainer(1, repConfig, OWNER, new ExcludeList(), storageTier);
      assertThat(allocatedContainers)
          .withFailMessage("Provided existing container for request " + i)
          .doesNotContain(container);
      allocatedContainers.add(container);
    }
    return allocatedContainers;
  }

  private void assertReusesExisting(Set<ContainerInfo> existing, int n)
      throws IOException {
    assertReusesExisting(existing, n, StorageTier.getDefaultTier());
  }

  private void assertReusesExisting(Set<ContainerInfo> existing, int n, StorageTier storageTier)
      throws IOException {
    for (int i = 0; i < 3 * n; i++) {
      ContainerInfo container =
          provider.getContainer(1, repConfig, OWNER, new ExcludeList(), storageTier);
      assertThat(existing)
          .withFailMessage("Provided new container for request " + i)
          .contains(container);
    }
  }

  private void assertPipelineTier(ContainerInfo container, StorageTier expectedTier)
      throws IOException {
    assertThat(pipelineManager.getPipeline(container.getPipelineID()).getSupportedStorageTier())
        .isEqualTo(expectedTier);
  }

  @ParameterizedTest
  @MethodSource("policies")
  public void testPiplineLimitIgnoresExcludedPipelines(
      PipelineChoosePolicy policy) throws IOException {
    provider = createSubject(policy);
    Set<ContainerInfo> allocatedContainers = new HashSet<>();
    for (int i = 0; i < providerConf.getMinimumPipelines(); i++) {
      ContainerInfo container = provider.getContainer(
          1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier());
      allocatedContainers.add(container);
    }
    // We have the min limit of pipelines, but then exclude one. It should use
    // one of the existing rather than creating a new one, as the limit is
    // checked against all pipelines, not just the filtered list
    ExcludeList exclude = new ExcludeList();
    PipelineID excludedID = allocatedContainers
        .stream().findFirst().get().getPipelineID();
    exclude.addPipeline(excludedID);

    ContainerInfo c = provider.getContainer(1, repConfig, OWNER, exclude, StorageTier.getDefaultTier());
    assertNotEquals(excludedID, c.getPipelineID());
    assertThat(allocatedContainers).contains(c);
  }

  @ParameterizedTest
  @MethodSource("policies")
  public void testNewPipelineNotCreatedIfAllPipelinesExcluded(
      PipelineChoosePolicy policy) throws IOException {
    final int nodeCount = nodeManager.getNodeCount(null, null);
    providerConf.setMinimumPipelines(nodeCount);
    provider = createSubject(policy);
    Set<ContainerInfo> allocatedContainers = new HashSet<>();
    for (int i = 0; i < providerConf.getMinimumPipelines(); i++) {
      ContainerInfo container = provider.getContainer(
          1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier());
      allocatedContainers.add(container);
    }
    // We have the min limit of pipelines, but then exclude them all
    ExcludeList exclude = new ExcludeList();
    for (ContainerInfo c : allocatedContainers) {
      exclude.addPipeline(c.getPipelineID());
    }
    assertThrows(IOException.class, () -> provider.getContainer(
        1, repConfig, OWNER, exclude, StorageTier.getDefaultTier()));
  }

  @ParameterizedTest
  @MethodSource("policies")
  void newPipelineCreatedIfSoftLimitReached(PipelineChoosePolicy policy)
      throws IOException {

    providerConf.setMinimumPipelines(1);
    provider = createSubject(policy);
    ContainerInfo container = provider.getContainer(
        1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier());

    ExcludeList exclude = new ExcludeList();
    exclude.addPipeline(container.getPipelineID());
    exclude.addDatanode(
        pipelineManager.getPipeline(container.getPipelineID()).getFirstNode());

    ContainerInfo newContainer = provider.getContainer(
        1, repConfig, OWNER, exclude, StorageTier.getDefaultTier());
    assertNotSame(container, newContainer);
  }

  @ParameterizedTest
  @MethodSource("policies")
  public void testNewPipelineNotCreatedIfAllContainersExcluded(
      PipelineChoosePolicy policy) throws IOException {
    final int nodeCount = nodeManager.getNodeCount(null, null);
    providerConf.setMinimumPipelines(nodeCount);
    provider = createSubject(policy);
    Set<ContainerInfo> allocatedContainers = new HashSet<>();
    for (int i = 0; i < providerConf.getMinimumPipelines(); i++) {
      ContainerInfo container = provider.getContainer(
          1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier());
      allocatedContainers.add(container);
    }
    // We have the min limit of pipelines, but then exclude all the associated
    // containers.
    ExcludeList exclude = new ExcludeList();
    for (ContainerInfo c : allocatedContainers) {
      exclude.addConatinerId(c.containerID());
    }
    assertThrows(IOException.class, () -> provider.getContainer(
        1, repConfig, OWNER, exclude, StorageTier.getDefaultTier()));
  }

  @ParameterizedTest
  @MethodSource("policies")
  public void testUnableToCreateAnyPipelinesThrowsException(
      PipelineChoosePolicy policy) throws IOException {
    pipelineManager = new MockPipelineManager(
        dbStore, scmhaManager, nodeManager) {
      @Override
      public Pipeline createPipeline(ReplicationConfig repConf,
          List<DatanodeDetails> excludedNodes,
          List<DatanodeDetails> favoredNodes,
          StorageTier storageTier) throws IOException {
        throw new IOException("Cannot create pipelines");
      }
    };
    provider = createSubject(policy);

    IOException ioException = assertThrows(IOException.class,
        () -> provider.getContainer(1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier()));
    assertThat(ioException.getMessage())
        .contains("Cannot create pipelines");
  }

  @ParameterizedTest
  @MethodSource("policies")
  public void testExistingPipelineReturnedWhenNewCannotBeCreated(
      PipelineChoosePolicy policy) throws IOException {
    pipelineManager = new MockPipelineManager(
        dbStore, scmhaManager, nodeManager) {

      private boolean throwError = false;

      @Override
      public Pipeline createPipeline(ReplicationConfig repConf,
          List<DatanodeDetails> excludedNodes,
          List<DatanodeDetails> favoredNodes,
          StorageTier storageTier)
          throws IOException {
        if (throwError) {
          throw new RocksDatabaseException("Cannot create pipelines");
        }
        throwError = true;
        return super.createPipeline(repConfig, storageTier);
      }
    };
    provider = createSubject(policy);

    IOException ioException = assertThrows(IOException.class,
        () -> provider.getContainer(1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier()));
    assertThat(ioException.getMessage())
        .contains("Cannot create pipelines");

    for (int i = 0; i < 5; i++) {
      ioException = assertThrows(IOException.class,
          () -> provider.getContainer(1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier()));
      assertThat(ioException.getMessage())
          .contains("Cannot create pipelines");
    }
  }

  @ParameterizedTest
  @MethodSource("policies")
  public void testNewContainerAllocatedAndPipelinesClosedIfNoSpaceInExisting(
      PipelineChoosePolicy policy) throws IOException {
    provider = createSubject(policy);
    Set<ContainerInfo> allocatedContainers =
        assertDistinctContainers(providerConf.getMinimumPipelines());
    // Update all the containers to make them nearly full, but with enough space
    // for an EC block to be striped across them.
    for (ContainerInfo c : allocatedContainers) {
      c.setUsedBytes(getMaxContainerSize() - 90 * 1024 * 1024);
    }

    // Get a new container of size 50 and ensure it is one of the original set.
    // We ask for a space of 50 MB, and will actually need 50 MB space.
    ContainerInfo newContainer =
        provider.getContainer(50 * 1024 * 1024, repConfig, OWNER,
            new ExcludeList(), StorageTier.getDefaultTier());
    assertNotNull(newContainer);
    assertThat(allocatedContainers).contains(newContainer);
    // Now get a new container where there is not enough space in the existing
    // and ensure a new container gets created.
    newContainer = provider.getContainer(
        128 * 1024 * 1024, repConfig, OWNER, new ExcludeList(),
        StorageTier.getDefaultTier());
    assertNotNull(newContainer);
    assertThat(allocatedContainers).doesNotContain(newContainer);
    // The original pipelines should all be closed, triggered by the lack of
    // space.
    for (ContainerInfo c : allocatedContainers) {
      Pipeline pipeline = pipelineManager.getPipeline(c.getPipelineID());
      assertEquals(CLOSED, pipeline.getPipelineState());
    }
  }

  @ParameterizedTest
  @MethodSource("policies")
  public void testPipelineNotFoundWhenAttemptingToUseExisting(
      PipelineChoosePolicy policy) throws IOException {
    // Ensure PM throws PNF exception when we ask for the containers in the
    // pipeline
    pipelineManager = new MockPipelineManager(
        dbStore, scmhaManager, nodeManager) {

      @Override
      public NavigableSet<ContainerID> getContainersInPipeline(PipelineID pipelineID) throws PipelineNotFoundException {
        throw new PipelineNotFoundException("Simulated exception");
      }
    };
    provider = createSubject(policy);

    Set<ContainerInfo> allocatedContainers =
        assertDistinctContainers(providerConf.getMinimumPipelines());

    // Now attempt to get a container - any attempt to use an existing with
    // throw PNF and then we must allocate a new one
    ContainerInfo newContainer =
        provider.getContainer(1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier());
    assertNotNull(newContainer);
    assertThat(allocatedContainers).doesNotContain(newContainer);
  }

  @ParameterizedTest
  @MethodSource("policies")
  public void testContainerNotFoundWhenAttemptingToUseExisting(
      PipelineChoosePolicy policy) throws IOException {
    provider = createSubject(policy);
    Set<ContainerInfo> allocatedContainers =
        assertDistinctContainers(providerConf.getMinimumPipelines());

    // Ensure ContainerManager always throws when a container is requested so
    // existing pipelines cannot be used
    doAnswer(call -> {
      throw ContainerNotFoundException.newInstanceForTesting();
    }).when(containerManager).getContainer(any(ContainerID.class));

    ContainerInfo newContainer =
        provider.getContainer(1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier());
    assertNotNull(newContainer);
    assertThat(allocatedContainers).doesNotContain(newContainer);

    // Ensure all the existing pipelines are closed
    for (ContainerInfo c : allocatedContainers) {
      Pipeline pipeline = pipelineManager.getPipeline(c.getPipelineID());
      assertEquals(CLOSED, pipeline.getPipelineState());
    }
  }

  @ParameterizedTest
  @MethodSource("policies")
  public void testPipelineOpenButContainerRemovedFromIt(
      PipelineChoosePolicy policy) throws IOException {
    // This can happen if the container close process is triggered from the DN.
    // When tha happens, CM will change the container state to CLOSING and
    // remove it from the container list in pipeline Manager.
    provider = createSubject(policy);
    Set<ContainerInfo> allocatedContainers = new HashSet<>();
    for (int i = 0; i < providerConf.getMinimumPipelines(); i++) {
      ContainerInfo container = provider.getContainer(
          1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier());
      assertThat(allocatedContainers).doesNotContain(container);
      allocatedContainers.add(container);
      // Remove the container from the pipeline to simulate closing it
      pipelineManager.removeContainerFromPipeline(
          container.getPipelineID(), container.containerID());
    }
    ContainerInfo newContainer = provider.getContainer(
        1, repConfig, OWNER, new ExcludeList(), StorageTier.getDefaultTier());
    assertThat(allocatedContainers).doesNotContain(newContainer);
    for (ContainerInfo c : allocatedContainers) {
      Pipeline pipeline = pipelineManager.getPipeline(c.getPipelineID());
      assertEquals(CLOSED, pipeline.getPipelineState());
    }
  }

  /**
   * Suppose there's a closed container but its pipeline is still open. This
   * pipeline is also present in the excludeList. Such a pipeline should not
   * be included in the count of open pipelines and should be closed.
   * @see <a href="https://issues.apache.org/jira/browse/HDDS-9142">...</a>
   */
  @ParameterizedTest
  @MethodSource("policies")
  public void testExcludedOpenPipelineWithClosedContainerIsClosed(
      PipelineChoosePolicy policy) throws IOException {
    int nodeCount = nodeManager.getNodeCount(
        org.apache.hadoop.hdds.scm.node.NodeStatus.inServiceHealthy());
    providerConf.setMinimumPipelines(nodeCount);
    provider = createSubject(policy);
    Set<ContainerInfo> allocated = assertDistinctContainers(nodeCount);
    assertEquals(nodeCount, allocated.size());

    ExcludeList excludeList = new ExcludeList();
    // close all of these containers
    for (ContainerInfo container : allocated) {
      // Remove the container from the pipeline to simulate closing the
      // container
      pipelineManager.removeContainerFromPipeline(
          container.getPipelineID(), container.containerID());
      excludeList.addPipeline(container.getPipelineID());
    }

    // expecting a new container to be created
    ContainerInfo containerInfo = provider.getContainer(1, repConfig, OWNER,
        excludeList, StorageTier.getDefaultTier());
    assertThat(allocated).doesNotContain(containerInfo);
    for (ContainerInfo c : allocated) {
      Pipeline pipeline = pipelineManager.getPipeline(c.getPipelineID());
      assertEquals(CLOSED, pipeline.getPipelineState());
    }
  }

  @ParameterizedTest
  @MethodSource("policies")
  public void testExcludedNodesPassedToCreatePipelineIfProvided(
      PipelineChoosePolicy policy) throws IOException {
    PipelineManager pipelineManagerSpy = spy(pipelineManager);
    provider = createSubject(pipelineManagerSpy, policy);
    ExcludeList excludeList = new ExcludeList();

    // EmptyList should be passed if there are no nodes excluded.
    ContainerInfo container = provider.getContainer(
        1, repConfig, OWNER, excludeList, StorageTier.getDefaultTier());
    assertNotNull(container);

    verify(pipelineManagerSpy).createPipeline(repConfig,
        Collections.emptyList(), Collections.emptyList(),
        StorageTier.getDefaultTier());

    // If nodes are excluded then the excluded nodes should be passed through to
    // the create pipeline call.
    excludeList.addDatanode(MockDatanodeDetails.randomDatanodeDetails());
    List<DatanodeDetails> excludedNodes =
        new ArrayList<>(excludeList.getDatanodes());

    container = provider.getContainer(
        1, repConfig, OWNER, excludeList, StorageTier.getDefaultTier());
    assertNotNull(container);
    verify(pipelineManagerSpy).createPipeline(repConfig, excludedNodes,
        Collections.emptyList(), StorageTier.getDefaultTier());
  }

  /**
   * A new pipeline gets a container of the requested tier, and the pipeline carries that tier too.
   */
  @ParameterizedTest
  @MethodSource("policies")
  public void testNewContainerAndPipelineHaveRequestedTier(PipelineChoosePolicy policy) throws IOException {
    provider = createSubject(policy);
    for (StorageTier tier : Arrays.asList(StorageTier.SSD, StorageTier.DISK, StorageTier.ARCHIVE)) {
      ContainerInfo container = provider.getContainer(1, repConfig, OWNER, new ExcludeList(), tier);
      assertThat(container.getStorageTier()).isEqualTo(tier);
      assertPipelineTier(container, tier);
    }
  }

  /**
   * Once the pipeline limit is reached for a tier, further requests for that tier reuse its existing containers.
   */
  @ParameterizedTest
  @MethodSource("policies")
  public void testExistingContainerIsReusedForSameTier(PipelineChoosePolicy policy) throws IOException {
    provider = createSubject(policy);
    int pipelineLimit = providerConf.getMinimumPipelines();
    Set<ContainerInfo> allocated = assertDistinctContainers(pipelineLimit, StorageTier.SSD);
    assertReusesExisting(allocated, pipelineLimit, StorageTier.SSD);
  }

  /**
   * Pipelines of two tiers are counted separately: reaching the limit for one tier does not stop the other
   * tier from creating its own pipelines, and each tier then reuses only its own containers.
   */
  @ParameterizedTest
  @MethodSource("policies")
  public void testEachTierGetsItsOwnPipelinesAndReusesOnlyThose(PipelineChoosePolicy policy) throws IOException {
    provider = createSubject(policy);
    int pipelineLimit = providerConf.getMinimumPipelines();
    Set<ContainerInfo> ssd = assertDistinctContainers(pipelineLimit, StorageTier.SSD);
    Set<ContainerInfo> disk = assertDistinctContainers(pipelineLimit, StorageTier.DISK);

    assertThat(disk).doesNotContainAnyElementsOf(ssd);
    for (ContainerInfo container : disk) {
      assertPipelineTier(container, StorageTier.DISK);
    }
    assertReusesExisting(ssd, pipelineLimit, StorageTier.SSD);
    assertReusesExisting(disk, pipelineLimit, StorageTier.DISK);
  }

  /**
   * A request for one tier never gets a container of another tier, even when those containers have space.
   */
  @ParameterizedTest
  @MethodSource("policies")
  public void testContainerOfOtherTierIsNeverReused(PipelineChoosePolicy policy) throws IOException {
    provider = createSubject(policy);
    int pipelineLimit = providerConf.getMinimumPipelines();
    assertDistinctContainers(pipelineLimit, StorageTier.SSD);

    for (int i = 0; i < 3 * pipelineLimit; i++) {
      ContainerInfo container = provider.getContainer(1, repConfig, OWNER, new ExcludeList(), StorageTier.DISK);
      assertThat(container.getStorageTier()).isEqualTo(StorageTier.DISK);
      assertPipelineTier(container, StorageTier.DISK);
    }
  }

  /**
   * A container created before storage tiers existed has no tier. It must not be reused for any tier;
   * its pipeline is closed instead, and a new container is allocated.
   */
  @ParameterizedTest
  @MethodSource("policies")
  public void testContainerWithoutTierIsNotReused(PipelineChoosePolicy policy) throws IOException {
    // Limit of one pipeline, so the second request has to look at the existing pipeline.
    providerConf.setMinimumPipelines(1);
    nodeManager.setNumHealthyVolumes(0);
    stubContainerAllocation(pipeline -> null);
    provider = createSubject(policy);

    ContainerInfo legacy = provider.getContainer(1, repConfig, OWNER, new ExcludeList(), StorageTier.SSD);
    assertThat(legacy.getStorageTier()).isNull();

    ContainerInfo next = provider.getContainer(1, repConfig, OWNER, new ExcludeList(), StorageTier.SSD);
    assertThat(next.containerID()).isNotEqualTo(legacy.containerID());
    assertThat(pipelineManager.getPipeline(legacy.getPipelineID()).getPipelineState()).isEqualTo(CLOSED);
  }

  /**
   * A container whose tier differs from the requested tier must not be reused, even though it has a tier.
   * Its pipeline is closed instead, and a new container is allocated.
   */
  @ParameterizedTest
  @MethodSource("policies")
  public void testContainerOfMismatchedTierIsNotReused(PipelineChoosePolicy policy) throws IOException {
    // Limit of one pipeline, so the second request has to look at the existing pipeline.
    providerConf.setMinimumPipelines(1);
    nodeManager.setNumHealthyVolumes(0);
    // The pipeline is created for DISK, but its container reports SSD.
    stubContainerAllocation(pipeline -> StorageTier.SSD);
    provider = createSubject(policy);

    ContainerInfo mismatched = provider.getContainer(1, repConfig, OWNER, new ExcludeList(), StorageTier.DISK);
    assertThat(mismatched.getStorageTier()).isEqualTo(StorageTier.SSD);
    assertPipelineTier(mismatched, StorageTier.DISK);

    ContainerInfo next = provider.getContainer(1, repConfig, OWNER, new ExcludeList(), StorageTier.DISK);
    assertThat(next.containerID()).isNotEqualTo(mismatched.containerID());
    assertThat(pipelineManager.getPipeline(mismatched.getPipelineID()).getPipelineState()).isEqualTo(CLOSED);
  }

  private ContainerInfo createContainer(Pipeline pipeline,
      ReplicationConfig repConf, long containerID, StorageTier storageTier) {
    return new ContainerInfo.Builder()
        .setContainerID(containerID)
        .setOwner(OWNER)
        .setReplicationConfig(repConf)
        .setState(HddsProtos.LifeCycleState.OPEN)
        .setPipelineID(pipeline.getId())
        .setNumberOfKeys(0)
        .setUsedBytes(0)
        .setSequenceId(0)
        .setDeleteTransactionId(0)
        .setStorageTier(storageTier)
        .build();
  }

  private long getMaxContainerSize() {
    return (long)conf.getStorageSize(
        ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE,
        ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE_DEFAULT, BYTES);
  }

}
