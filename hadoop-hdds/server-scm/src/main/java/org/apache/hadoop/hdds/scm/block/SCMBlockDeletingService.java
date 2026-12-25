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

package org.apache.hadoop.hdds.scm.block;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_BLOCK_DELETING_SERVICE_TIMEOUT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_BLOCK_DELETING_SERVICE_TIMEOUT_DEFAULT;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.io.IOException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.conf.ReconfigurationHandler;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DeletedBlocksTransaction;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto.Type;
import org.apache.hadoop.hdds.scm.ScmConfig;
import org.apache.hadoop.hdds.scm.events.SCMEvents;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.SCMService;
import org.apache.hadoop.hdds.scm.ha.SCMServiceManager;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.node.states.NodeNotFoundException;
import org.apache.hadoop.hdds.server.events.EventPublisher;
import org.apache.hadoop.hdds.utils.BackgroundService;
import org.apache.hadoop.hdds.utils.BackgroundTask;
import org.apache.hadoop.hdds.utils.BackgroundTaskQueue;
import org.apache.hadoop.hdds.utils.BackgroundTaskResult.EmptyTaskResult;
import org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration;
import org.apache.hadoop.ozone.protocol.commands.CommandForDatanode;
import org.apache.hadoop.ozone.protocol.commands.DeleteBlocksCommand;
import org.apache.hadoop.util.Time;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A background service running in SCM to delete blocks. This service scans
 * block deletion log in certain interval and caches block deletion commands
 * in {@link org.apache.hadoop.hdds.scm.node.CommandQueue}, asynchronously
 * SCM HB thread polls cached commands and sends them to datanode for physical
 * processing.
 */
public class SCMBlockDeletingService extends BackgroundService
    implements SCMService {

  static final Logger LOG =
      LoggerFactory.getLogger(SCMBlockDeletingService.class);

  private static final int BLOCK_DELETING_SERVICE_CORE_POOL_SIZE = 1;
  // How many datanodes to log in retryOnly mode.
  private static final int TOP_RETRIED_DATANODES = 5;
  private final DeletedBlockLog deletedBlockLog;
  private final NodeManager nodeManager;
  private final EventPublisher eventPublisher;
  private final SCMContext scmContext;
  private final ScmConfig scmConf;

  private final ScmBlockDeletingServiceMetrics metrics;

  /**
   * SCMService related variables.
   */
  private final Lock serviceLock = new ReentrantLock();
  private ServiceStatus serviceStatus = ServiceStatus.PAUSING;

  private long safemodeExitMillis = 0;
  private final long safemodeExitRunDelayMillis;
  private final long deleteBlocksPendingCommandLimit;
  private final Clock clock;
  private final int transactionToDNsCommitMapLimit;

  @SuppressWarnings("parameternumber")
  public SCMBlockDeletingService(DeletedBlockLog deletedBlockLog,
             NodeManager nodeManager, EventPublisher eventPublisher,
             SCMContext scmContext, SCMServiceManager serviceManager,
             ConfigurationSource conf,
      ScmConfig scmConfig, ScmBlockDeletingServiceMetrics metrics,
             Clock clock, ReconfigurationHandler reconfigurationHandler) {
    super("SCMBlockDeletingService",
        scmConfig.getBlockDeletionInterval().toMillis(),
        TimeUnit.MILLISECONDS, BLOCK_DELETING_SERVICE_CORE_POOL_SIZE,
        conf.getTimeDuration(OZONE_BLOCK_DELETING_SERVICE_TIMEOUT,
            OZONE_BLOCK_DELETING_SERVICE_TIMEOUT_DEFAULT,
            TimeUnit.MILLISECONDS), scmContext.threadNamePrefix());

    this.safemodeExitRunDelayMillis = conf.getTimeDuration(
        HddsConfigKeys.HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT,
        HddsConfigKeys.HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT_DEFAULT,
        TimeUnit.MILLISECONDS);
    DatanodeConfiguration dnConf =
        conf.getObject(DatanodeConfiguration.class);
    this.deleteBlocksPendingCommandLimit = dnConf.getBlockDeleteQueueLimit();
    this.transactionToDNsCommitMapLimit = scmConfig.getTransactionToDNsCommitMapLimit();
    this.clock = clock;
    this.deletedBlockLog = deletedBlockLog;
    this.nodeManager = nodeManager;
    this.eventPublisher = eventPublisher;
    this.scmContext = scmContext;
    this.metrics = metrics;
    scmConf = scmConfig;
    Preconditions.checkArgument(scmConf.getBlockDeletionLimit() > 0,
        "Block deletion limit should be positive.");
    reconfigurationHandler.register(scmConf);

    // register SCMBlockDeletingService to SCMServiceManager
    serviceManager.register(this);
  }

  @Override
  public BackgroundTaskQueue getTasks() {
    BackgroundTaskQueue queue = new BackgroundTaskQueue();
    queue.add(new DeletedBlockTransactionScanner());
    return queue;
  }

  private class DeletedBlockTransactionScanner implements BackgroundTask {

    @Override
    public int getPriority() {
      return 1;
    }

    @Override
    public EmptyTaskResult call() throws Exception {
      if (!shouldRun()) {
        return EmptyTaskResult.newResult();
      }

      long startTime = Time.monotonicNow();
      // Scan SCM DB in HB interval and collect a throttled list of
      // to delete blocks.

      if (LOG.isDebugEnabled()) {
        LOG.debug("Running DeletedBlockTransactionScanner");
      }
      List<DatanodeDetails> datanodes =
          nodeManager.getNodes(NodeStatus.inServiceHealthy());
      if (datanodes != null) {
        try {
          // When DN node is healthy and in-service, and their number of
          // 'deleteBlocks' type commands is below the limit.
          // These nodes will be considered for this iteration.
          final Set<DatanodeDetails> included =
              getDatanodesWithinCommandLimit(datanodes);
          int blockDeletionLimit = getBlockDeleteTXNum();
          // Over the limit, new transactions are held back but those already
          // sent keep being retried (and timed out commands cleaned up), so
          // the map can still drain instead of waiting for ACKs forever.
          int txnToDNsCommitMapSize = deletedBlockLog.getTransactionToDNsCommitMapSize();
          boolean retryOnly = txnToDNsCommitMapSize >= transactionToDNsCommitMapLimit;
          if (retryOnly) {
            LOG.warn("Skipping new block deletion transactions as transactionToDNsCommitMap size = {}, " +
                "exceeds threshold {}, only retrying the ones already sent",
                txnToDNsCommitMapSize, transactionToDNsCommitMapLimit);
          }
          DatanodeDeletedBlockTransactions transactions =
              deletedBlockLog.getTransactions(blockDeletionLimit, included, retryOnly);

          if (transactions.isEmpty()) {
            return EmptyTaskResult.newResult();
          }
          if (retryOnly) {
            LOG.warn("Retrying transactions not acknowledged yet, top datanodes: {}",
                topRetriedDatanodes(transactions, included, TOP_RETRIED_DATANODES));
          }

          Set<Long> processedTxIDs = new HashSet<>();
          for (Map.Entry<DatanodeID, List<DeletedBlocksTransaction>> entry :
              transactions.getDatanodeTransactionMap().entrySet()) {
            DatanodeID dnId = entry.getKey();
            List<DeletedBlocksTransaction> dnTXs = entry.getValue();
            if (!dnTXs.isEmpty()) {
              Set<Long> dnTxSet = dnTXs.stream()
                  .map(DeletedBlocksTransaction::getTxID)
                  .collect(Collectors.toSet());
              long blocksToDn =
                  transactions.getNumberOfBlocksForDatanode(dnId);
              processedTxIDs.addAll(dnTxSet);
              DeleteBlocksCommand command = new DeleteBlocksCommand(dnTXs);
              command.setTerm(scmContext.getTermOfLeader());
              deletedBlockLog.recordTransactionCreated(dnId, command.getId(),
                  dnTxSet);
              eventPublisher.fireEvent(SCMEvents.DATANODE_COMMAND,
                  new CommandForDatanode<>(dnId, command));
              metrics.incrNumBlockDeletionSentDN(dnId, blocksToDn);
              metrics.incrBlockDeletionCommandSent();
              metrics.incrBlockDeletionTransactionsOnDatanodes(dnTXs.size());
              metrics.incrDNCommandsSent(dnId, 1);
              if (LOG.isDebugEnabled()) {
                LOG.debug(
                    "Added delete block command for datanode {} in the queue,"
                        + " number of delete block transactions: {}{}", dnId,
                    dnTXs.size(), LOG.isTraceEnabled() ?
                        ", TxID list: " + String.join(",",
                            transactions.getTransactionIDList(dnId)) : "");
              }
            }
          }
          metrics.incrTotalBlockSentToDNForDeletion(transactions.getBlocksDeleted());
          LOG.info("Totally added {} blocks to be deleted for"
              + " {} datanodes / {} totalnodes, limit per iteration : {} blocks, task elapsed time: {}ms",
              transactions.getBlocksDeleted(),
              transactions.getDatanodeTransactionMap().size(),
              included.size(),
              blockDeletionLimit,
              Time.monotonicNow() - startTime);
          deletedBlockLog.incrementCount(new ArrayList<>(processedTxIDs));
        } catch (NotLeaderException nle) {
          LOG.warn("Skip current run, since not leader any more.", nle);
        } catch (NodeNotFoundException e) {
          LOG.error("Datanode not found in NodeManager. Should not happen", e);
        } catch (IOException e) {
          // We may tolerate a number of failures for sometime
          // but if it continues to fail, at some point we need to raise
          // an exception and probably fail the SCM ? At present, it simply
          // continues to retry the scanning.
          LOG.error("Failed to get block deletion transactions from delTX log",
              e);
        }
      }


      return EmptyTaskResult.newResult();
    }
  }

  /**
   * @return the datanodes which get the most transactions in this round,
   * as "host=count" sorted by count, which are the ones the commit map
   * is waiting for in retryOnly mode.
   */
  @VisibleForTesting
  static String topRetriedDatanodes(DatanodeDeletedBlockTransactions transactions,
      Collection<DatanodeDetails> datanodes, int limit) {
    final Map<DatanodeID, DatanodeDetails> byId = datanodes.stream()
        .collect(Collectors.toMap(DatanodeDetails::getID, Function.identity(), (a, b) -> a));
    return transactions.getDatanodeTransactionMap().entrySet().stream()
        .sorted((a, b) -> Integer.compare(b.getValue().size(), a.getValue().size()))
        .limit(limit)
        .map(e -> {
          final DatanodeDetails dn = byId.get(e.getKey());
          return (dn != null ? dn.getHostName() : e.getKey().toString())
              + "=" + e.getValue().size();
        })
        .collect(Collectors.joining(", "));
  }

  @VisibleForTesting
  public void setBlockDeleteTXNum(int numTXs) {
    Preconditions.checkArgument(numTXs > 0,
        "Block deletion limit should be positive.");
    scmConf.setBlockDeletionLimit(numTXs);
  }

  public int getBlockDeleteTXNum() {
    return scmConf.getBlockDeletionLimit();
  }

  @Override
  public void notifyStatusChanged() {
    serviceLock.lock();
    try {
      if (scmContext.isLeaderReady() && !scmContext.isInSafeMode()) {
        if (serviceStatus != ServiceStatus.RUNNING) {
          LOG.info("notifyStatusChanged" + ":" + ServiceStatus.RUNNING);
          safemodeExitMillis = clock.millis();
          serviceStatus = ServiceStatus.RUNNING;
        }
      } else {
        serviceStatus = ServiceStatus.PAUSING;
      }
    } finally {
      serviceLock.unlock();
    }
  }

  @Override
  public boolean shouldRun() {
    serviceLock.lock();
    try {
      long alreadyWaitTimeInMillis = clock.millis() - safemodeExitMillis;
      boolean run = serviceStatus == ServiceStatus.RUNNING &&
          (alreadyWaitTimeInMillis >= safemodeExitRunDelayMillis);
      LOG.debug(
          "Check scm block delete run: {} serviceStatus: {} " +
              "safemodeExitRunDelayMillis: {} alreadyWaitTimeInMillis: {}",
          run, serviceStatus, safemodeExitRunDelayMillis,
          alreadyWaitTimeInMillis);
      return run;
    } finally {
      serviceLock.unlock();
    }
  }

  @Override
  public String getServiceName() {
    return SCMBlockDeletingService.class.getSimpleName();
  }

  @Override
  public void stop() {
    shutdown();
  }

  @VisibleForTesting
  public ScmBlockDeletingServiceMetrics getMetrics() {
    return this.metrics;
  }

  /**
   * Filters and returns a set of healthy datanodes that have not exceeded
   * the deleteBlocksPendingCommandLimit.
   *
   * @param datanodes a list of DatanodeDetails
   * @return a set of filtered DatanodeDetails
   */
  @VisibleForTesting
  protected Set<DatanodeDetails> getDatanodesWithinCommandLimit(
      List<DatanodeDetails> datanodes) throws NodeNotFoundException {
    final Set<DatanodeDetails> included = new HashSet<>();
    for (DatanodeDetails dn : datanodes) {
      if (nodeManager.getTotalDatanodeCommandCount(dn, Type.deleteBlocksCommand) < deleteBlocksPendingCommandLimit
          && nodeManager.getCommandQueueCount(dn.getID(), Type.deleteBlocksCommand) < 2) {
        included.add(dn);
      }
    }
    return included;
  }
}
