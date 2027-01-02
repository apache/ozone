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

package org.apache.hadoop.ozone.om.exceptions;

import java.io.IOException;

/**
 * Exception thrown by
 * {@link org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB} when
 * an OM follower rejects a LOCAL_LEASE read, because local lease is disabled on it or it fails the local lease check.
 * The client should retry the read on the leader without disabling follower read.
 *
 * @see OMLocalLeaseLeaderUnknownException for a rejection by a follower that does not know the leader.
 */
public class OMLocalLeaseReadException extends IOException {

  private final String suggestedLeaderNodeId;

  /** Used by Hadoop RPC to recreate the exception on the client, which loses the suggested leader. */
  public OMLocalLeaseReadException(String message) {
    this(message, null);
  }

  public OMLocalLeaseReadException(String message, String suggestedLeaderNodeId) {
    super(message);
    this.suggestedLeaderNodeId = suggestedLeaderNodeId;
  }

  public String getSuggestedLeaderNodeId() {
    return suggestedLeaderNodeId;
  }
}
