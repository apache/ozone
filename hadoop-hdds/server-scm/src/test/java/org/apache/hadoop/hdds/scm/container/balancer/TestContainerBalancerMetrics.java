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

package org.apache.hadoop.hdds.scm.container.balancer;

import static org.apache.hadoop.hdds.scm.container.balancer.MoveManager.MoveResult.COMPLETED;
import static org.apache.hadoop.hdds.scm.container.balancer.MoveManager.MoveResult.DELETION_FAIL_TIME_OUT;
import static org.apache.hadoop.hdds.scm.container.balancer.MoveManager.MoveResult.REPLICATION_FAIL_TIME_OUT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.EnumSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link ContainerBalancerMetrics}, in particular that
 * {@link ContainerBalancerMetrics.Outcome#of} buckets every
 * {@link MoveManager.MoveResult} the same way the headline move counters do.
 */
class TestContainerBalancerMetrics {

  private static final Set<MoveManager.MoveResult> TIMEOUT_RESULTS =
      EnumSet.of(REPLICATION_FAIL_TIME_OUT, DELETION_FAIL_TIME_OUT);

  @Test
  void completedMapsToCompleted() {
    assertEquals(ContainerBalancerMetrics.Outcome.COMPLETED,
        ContainerBalancerMetrics.Outcome.of(COMPLETED));
  }

  @Test
  void timeoutResultsMapToTimeout() {
    for (MoveManager.MoveResult result : TIMEOUT_RESULTS) {
      assertEquals(ContainerBalancerMetrics.Outcome.TIMEOUT,
          ContainerBalancerMetrics.Outcome.of(result),
          result + " should be counted as a timeout");
    }
  }

  @Test
  void allOtherKnownResultsMapToFailed() {
    for (MoveManager.MoveResult result : MoveManager.MoveResult.values()) {
      if (result == COMPLETED || TIMEOUT_RESULTS.contains(result)) {
        continue;
      }
      assertEquals(ContainerBalancerMetrics.Outcome.FAILED,
          ContainerBalancerMetrics.Outcome.of(result),
          result + " should be counted as a failure");
    }
  }

  @Test
  void everyMoveResultIsClassified() {
    // The headline counters rely on every known MoveResult landing in a
    // counted bucket; NONE is reserved for null and future, unhandled values.
    for (MoveManager.MoveResult result : MoveManager.MoveResult.values()) {
      assertNotEquals(ContainerBalancerMetrics.Outcome.NONE,
          ContainerBalancerMetrics.Outcome.of(result),
          result + " is not classified into any counted bucket");
    }
  }

  @Test
  void nullResultMapsToNone() {
    assertEquals(ContainerBalancerMetrics.Outcome.NONE,
        ContainerBalancerMetrics.Outcome.of(null));
  }
}
