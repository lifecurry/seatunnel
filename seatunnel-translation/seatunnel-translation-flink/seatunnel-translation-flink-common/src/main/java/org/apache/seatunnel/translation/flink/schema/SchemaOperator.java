/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.translation.flink.schema;

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.source.SupportSchemaEvolution;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.coordinator.SchemaResponse;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.event.TableEvent;
import org.apache.seatunnel.api.table.schema.exception.SchemaValidationException;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.translation.flink.schema.coordinator.LocalSchemaCoordinator;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/** operators added to the source and transformer pipelines to handle schema evolution */
@Slf4j
public class SchemaOperator extends AbstractStreamOperator<SeaTunnelRow>
        implements OneInputStreamOperator<SeaTunnelRow, SeaTunnelRow> {
    private final Map<TableIdentifier, CatalogTable> localSchemaState;
    private String jobId;
    private final SupportSchemaEvolution source;
    private final Config pluginConfig;
    private final AtomicReference<CompletableFuture<SchemaResponse>> currentSchemaChangeFuture =
            new AtomicReference<>();
    private volatile Long lastProcessedEventTime;
    private transient LocalSchemaCoordinator coordinator;
    private transient Map<String, List<BufferedDataRow>> bufferedDataRows;
    private volatile boolean schemaChangePending = false;
    private volatile CompletableFuture<Boolean> pendingSchemaFuture = null;

    public SchemaOperator(String jobId, SupportSchemaEvolution source, Config pluginConfig) {
        this.jobId = jobId;
        this.source = source;
        this.pluginConfig = pluginConfig;
        this.localSchemaState = new ConcurrentHashMap<>();
    }

    @Override
    public void open() throws Exception {
        super.open();
        String flinkJobId = getRuntimeContext().getJobId().toString();
        if (!flinkJobId.equals(this.jobId)) {
            this.jobId = flinkJobId;
        }
        this.bufferedDataRows = new ConcurrentHashMap<>();
        this.coordinator = LocalSchemaCoordinator.getInstance();

        log.info("SchemaOperator opened for job: {}", this.jobId);
    }

    @Override
    public void processElement(StreamRecord<SeaTunnelRow> streamRecord) throws Exception {
        SeaTunnelRow element = streamRecord.getValue();

        if (!isSchemaEvolutionEnabled(pluginConfig)) {
            output.collect(new StreamRecord<>(element, streamRecord.getTimestamp()));
            return;
        }

        if ("__SCHEMA_CHANGE_EVENT__".equals(element.getTableId())
                && element.getOptions() != null) {
            Object object = element.getOptions().get("schema_change_event");
            if (object instanceof SchemaChangeEvent) {
                handleSchemaChangeEvent((SchemaChangeEvent) object);
                return;
            }
        }

        if (schemaChangePending && pendingSchemaFuture != null) {
            String tableId = element.getTableId();
            if (tableId != null) {
                String key = tableId + "#" + System.currentTimeMillis();
                bufferedDataRows
                        .computeIfAbsent(key, k -> new ArrayList<>())
                        .add(new BufferedDataRow(element, streamRecord.getTimestamp()));
                return;
            }
        }

        output.collect(new StreamRecord<>(element, streamRecord.getTimestamp()));
    }

    private void handleSchemaChangeEvent(SchemaChangeEvent schemaChangeEvent) throws Exception {
        List<SchemaChangeType> supportedTypes = source.supports();
        if (supportedTypes == null || supportedTypes.isEmpty()) {
            log.info(
                    "Source: {} does not support any schema change types, skipping schema change event",
                    source);
            return;
        }

        if (!isSchemaChangeSupported(schemaChangeEvent, supportedTypes)) {
            log.warn(
                    "Schema change type {} not supported by source {}, skipping",
                    schemaChangeEvent.getEventType(),
                    source);
            return;
        }

        processSchemaChangeEventAsync(schemaChangeEvent);
    }

    private boolean isSchemaEvolutionEnabled(Config pluginConfig) {
        if (pluginConfig.hasPath("schema-changes.enabled")) {
            return pluginConfig.getBoolean("schema-changes.enabled");
        }

        if (pluginConfig.hasPath("debezium")) {
            Config debeziumConfig = pluginConfig.getConfig("debezium");
            if (debeziumConfig.hasPath("schema.changes.enabled")) {
                return debeziumConfig.getBoolean("schema.changes.enabled");
            }
        }

        return false;
    }

    private boolean isSchemaChangeSupported(
            SchemaChangeEvent event, List<SchemaChangeType> supportedTypes) {
        switch (event.getEventType()) {
            case SCHEMA_CHANGE_ADD_COLUMN:
                return supportedTypes.contains(SchemaChangeType.ADD_COLUMN);
            case SCHEMA_CHANGE_DROP_COLUMN:
                return supportedTypes.contains(SchemaChangeType.DROP_COLUMN);
            case SCHEMA_CHANGE_MODIFY_COLUMN:
                return supportedTypes.contains(SchemaChangeType.UPDATE_COLUMN);
            case SCHEMA_CHANGE_CHANGE_COLUMN:
                return supportedTypes.contains(SchemaChangeType.RENAME_COLUMN);
            case SCHEMA_CHANGE_UPDATE_COLUMNS:
                return supportedTypes.contains(SchemaChangeType.ADD_COLUMN)
                        || supportedTypes.contains(SchemaChangeType.DROP_COLUMN)
                        || supportedTypes.contains(SchemaChangeType.UPDATE_COLUMN)
                        || supportedTypes.contains(SchemaChangeType.RENAME_COLUMN);
            default:
                log.error("Unknown schema change event type: {}", event.getEventType());
                throw SchemaValidationException.unsupportedChangeType(
                        event.tableIdentifier(), jobId);
        }
    }

    private void processSchemaChangeEventAsync(SchemaChangeEvent schemaChangeEvent) {
        TableIdentifier tableId = schemaChangeEvent.tableIdentifier();
        long eventTime = schemaChangeEvent.getCreatedTime();

        try {
            if (lastProcessedEventTime != null && eventTime <= lastProcessedEventTime) {
                throw SchemaValidationException.outdatedEvent(
                        tableId, jobId, eventTime, lastProcessedEventTime);
            }

            if (schemaChangeEvent instanceof TableEvent) {
                schemaChangeEvent.setJobId(jobId);
            }

            log.info(
                    "Starting async schema change processing for table: {}, job: {}, event time: {}",
                    tableId,
                    jobId,
                    eventTime);

            String key = createKey(tableId, eventTime);
            schemaChangePending = true;
            bufferedDataRows.put(key, new ArrayList<>());

            sendSchemaChangeEventToDownstream(schemaChangeEvent);
            updateLocalSchemaState(tableId, schemaChangeEvent.getChangeAfter());
            lastProcessedEventTime = eventTime;

            pendingSchemaFuture =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    log.info(
                                            "Waiting for schema change confirmation for table {} (epoch {}). Business data buffered, checkpoint barriers can pass.",
                                            tableId,
                                            eventTime);
                                    long timeoutMs = 300_000L;
                                    boolean success =
                                            coordinator.requestSchemaChange(
                                                    tableId,
                                                    schemaChangeEvent,
                                                    eventTime,
                                                    timeoutMs);

                                    if (success) {
                                        log.info(
                                                "Schema change for table {} (epoch {}) confirmed successfully by all sink subtasks via checkpoint completion.",
                                                tableId,
                                                eventTime);
                                    } else {
                                        log.error(
                                                "Schema change for table {} (epoch {}) failed or timed out.",
                                                tableId,
                                                eventTime);
                                    }

                                    return success;
                                } catch (Exception e) {
                                    log.error(
                                            "Error during async schema change processing for table {} (epoch {})",
                                            tableId,
                                            eventTime,
                                            e);
                                    return false;
                                }
                            });
            pendingSchemaFuture.whenComplete(
                    (success, throwable) -> {
                        try {
                            schemaChangePending = false;
                            pendingSchemaFuture = null;

                            if (throwable != null) {
                                log.error(
                                        "Schema change future completed with exception", throwable);
                            }

                            List<BufferedDataRow> bufferedRows = bufferedDataRows.remove(key);
                            if (bufferedRows != null && !bufferedRows.isEmpty()) {
                                log.info(
                                        "Releasing {} buffered data rows after schema change processing for table {}",
                                        bufferedRows.size(),
                                        tableId);
                                for (BufferedDataRow buffered : bufferedRows) {
                                    output.collect(
                                            new StreamRecord<>(buffered.row, buffered.timestamp));
                                }
                            }

                            log.info(
                                    "Async schema change processing completed for table {}, data flow resumed",
                                    tableId);

                        } catch (Exception e) {
                            log.error("Error during schema change completion handling", e);
                        }
                    });

            log.info(
                    "Async schema change processing initiated for table {}. Checkpoint barriers can propagate normally.",
                    tableId);

        } catch (Exception e) {
            log.error("Error starting async schema change processing", e);
            schemaChangePending = false;
            pendingSchemaFuture = null;
        }
    }

    private void sendSchemaChangeEventToDownstream(SchemaChangeEvent schemaChangeEvent) {
        log.info(
                "Broadcasting SchemaChangeEvent to all downstream sink subtasks for table: {}",
                schemaChangeEvent.tableIdentifier());
        SeaTunnelRow broadcastRow = new SeaTunnelRow(0);
        Map<String, Object> options = new HashMap<>();
        options.put("schema_change_broadcast", schemaChangeEvent);
        broadcastRow.setOptions(options);

        output.collect(new StreamRecord<>(broadcastRow));

        log.info(
                "SchemaChangeEvent broadcast sent for table: {}",
                schemaChangeEvent.tableIdentifier());
    }

    private void updateLocalSchemaState(TableIdentifier tableId, CatalogTable newSchema) {
        if (newSchema != null) {
            localSchemaState.put(tableId, newSchema);
            log.debug("Updated local schema state for table: {}", tableId);
        }
    }

    @Override
    public void close() throws Exception {
        try {
            CompletableFuture<SchemaResponse> future = currentSchemaChangeFuture.get();
            if (future != null && !future.isDone()) {
                log.info("Cancelling ongoing schema change request during close");
                future.cancel(true);
            }
        } catch (Exception e) {
            log.warn("Error during SchemaOperator cleanup", e);
        } finally {
            super.close();
        }
    }

    static class BufferedDataRow {
        final SeaTunnelRow row;
        final long timestamp;

        BufferedDataRow(SeaTunnelRow row, long timestamp) {
            this.row = row;
            this.timestamp = timestamp;
        }
    }

    private String createKey(TableIdentifier tableId, long epoch) {
        return tableId.toString() + "#" + epoch;
    }
}
