package io.cursus.client.eventstore;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cursus.client.connection.BlockingWireConnection;
import io.cursus.client.exception.CursusConnectionException;
import io.cursus.client.exception.CursusException;
import io.cursus.client.framework.EventEnvelope;
import io.cursus.client.framework.StreamStore;
import io.cursus.client.message.CursusMessage;
import io.cursus.client.protocol.ProtocolDecoder;
import io.cursus.client.transaction.TransactionalProducer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CursusEventStore implements AutoCloseable, StreamStore {

  private static final Logger log = LoggerFactory.getLogger(CursusEventStore.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private String addr;
  private final String topic;
  private final String producerId;
  private final int timeoutMs;
  private final String compressionType;
  private final String principal;
  private final String authToken;
  private final String tlsCertPath;
  private final String tlsKeyPath;
  private final TransactionalProducer batchProducer;
  private BlockingWireConnection connection;

  public CursusEventStore(String addr, String topic, String producerId) {
    this(List.of(addr), topic, producerId, 10000, "none", null, null);
  }

  public CursusEventStore(List<String> addrs, String topic, String producerId) {
    this(addrs, topic, producerId, 10000, "none", null, null);
  }

  public CursusEventStore(
      List<String> addrs,
      String topic,
      String producerId,
      int timeoutMs,
      String compressionType,
      String principal,
      String authToken) {
    this(addrs, topic, producerId, timeoutMs, compressionType, principal, authToken, null, null);
  }

  public CursusEventStore(
      List<String> addrs,
      String topic,
      String producerId,
      int timeoutMs,
      String compressionType,
      String principal,
      String authToken,
      String tlsCertPath,
      String tlsKeyPath) {
    if (addrs == null || addrs.isEmpty()) {
      throw new IllegalArgumentException("at least one broker address is required");
    }
    if ((principal == null || principal.isBlank()) != (authToken == null || authToken.isBlank())) {
      throw new IllegalArgumentException("principal and authToken must be configured together");
    }
    List<String> brokers = List.copyOf(addrs);
    this.addr = brokers.get(0);
    this.topic = topic;
    this.producerId = producerId;
    this.timeoutMs = timeoutMs;
    this.compressionType = compressionType == null ? "none" : compressionType;
    this.principal = principal;
    this.authToken = authToken;
    this.tlsCertPath = tlsCertPath;
    this.tlsKeyPath = tlsKeyPath;
    this.batchProducer =
        new TransactionalProducer(
            "stream-batch-" + UUID.randomUUID(),
            brokers,
            tlsCertPath,
            tlsKeyPath,
            this.compressionType,
            principal,
            authToken,
            timeoutMs,
            3,
            100);
  }

  private BlockingWireConnection getConnection() {
    if (connection == null) {
      connection =
          new BlockingWireConnection(
              addr, timeoutMs, compressionType, principal, authToken, tlsCertPath, tlsKeyPath);
    }
    return connection;
  }

  private void resetSocket() {
    if (connection != null) {
      try {
        connection.close();
      } catch (Exception ignored) {
      }
      connection = null;
    }
  }

  private void switchAddr(String newAddr) {
    if (newAddr != null && !newAddr.isEmpty()) {
      addr = newAddr;
    }
    resetSocket();
  }

  private String sendCommandOnce(String command) throws Exception {
    return new String(getConnection().sendCommand(command), StandardCharsets.UTF_8);
  }

  private String sendCommand(String command) throws Exception {
    return sendCommand(command, 6, true);
  }

  private String sendCommand(String command, int retries, boolean retryTopicErrors)
      throws Exception {
    String last = "";
    for (int attempt = 0; attempt <= retries; attempt++) {
      String resp = sendCommandOnce(command);
      last = resp;
      String leader = leaderFromError(resp);
      if (leader != null && attempt < retries) {
        switchAddr(leader);
        continue;
      }
      if (retryTopicErrors
          && resp.startsWith("ERROR:")
          && isRetryableTopicError(resp)
          && attempt < retries) {
        resetSocket();
        Thread.sleep(Math.min(50L * (attempt + 1), 500L));
        continue;
      }
      return resp;
    }
    return last;
  }

  private static String leaderFromError(String resp) {
    if (resp == null) return null;
    for (String part : resp.split("\\s+")) {
      if (part.startsWith("leader=") && part.length() > "leader=".length()) {
        return part.substring("leader=".length());
      }
    }
    String marker = "NOT_LEADER LEADER_IS";
    int idx = resp.indexOf(marker);
    if (idx < 0) return null;
    String rest = resp.substring(idx + marker.length()).trim();
    if (rest.isEmpty()) return null;
    return rest.split("\\s+")[0];
  }

  private static boolean isRetryableTopicError(String resp) {
    String text = resp == null ? "" : resp.toLowerCase();
    return text.contains("topic_not_found")
        || text.contains("no_raft_leader")
        || text.contains("leader_not_available");
  }

  public synchronized void createTopic(int partitions) {
    try {
      String resp =
          sendCommand(
              "CREATE topic=" + topic + " partitions=" + partitions + " event_sourcing=true",
              6,
              true);
      if (resp.startsWith("ERROR:")) {
        throw new CursusException("createTopic: " + resp);
      }
      if (!resp.startsWith("OK")) {
        throw new CursusException("createTopic: unexpected response: " + resp);
      }
      log.info("EventStore topic '{}' created with {} partitions", topic, partitions);
    } catch (CursusException e) {
      throw e;
    } catch (Exception e) {
      resetSocket();
      throw new CursusConnectionException("createTopic failed", e);
    }
  }

  public synchronized AppendResult append(String key, long expectedVersion, Event event) {
    try {
      int sv = event.getSchemaVersion() > 0 ? event.getSchemaVersion() : 1;
      StringBuilder cmd = new StringBuilder();
      cmd.append("APPEND_STREAM topic=")
          .append(topic)
          .append(" key=")
          .append(key)
          .append(" version=")
          .append(expectedVersion)
          .append(" event_type=")
          .append(event.getType())
          .append(" schema_version=")
          .append(sv)
          .append(" producerId=")
          .append(producerId);
      if (event.getMetadata() != null && !event.getMetadata().isEmpty()) {
        cmd.append(" metadata=").append(event.getMetadata());
      }
      cmd.append(" message=").append(event.getPayload());

      String resp = sendCommand(cmd.toString());
      if (resp.startsWith("ERROR:")) {
        throw new CursusException("append: " + resp);
      }
      return parseAppendResponse(resp);
    } catch (CursusException e) {
      throw e;
    } catch (Exception e) {
      resetSocket();
      throw new CursusConnectionException("append failed", e);
    }
  }

  /** Appends using the version before this event, matching the Go EventStore contract. */
  @Override
  public AppendResult appendExpected(String key, long currentVersion, Event event) {
    if (currentVersion < 0)
      throw new IllegalArgumentException("currentVersion must be nonnegative");
    return append(key, Math.addExact(currentVersion, 1), event);
  }

  /** Atomically appends consecutive events using the version before the first event. */
  @Override
  public void appendBatch(String key, long currentVersion, List<Event> events) {
    if (currentVersion < 0)
      throw new IllegalArgumentException("currentVersion must be nonnegative");
    if (events.isEmpty()) return;
    if (currentVersion > Long.MAX_VALUE - events.size()) {
      throw new ArithmeticException("event batch exceeds the maximum stream version");
    }
    synchronized (batchProducer) {
      batchProducer.beginTransaction();
      long version = currentVersion;
      try {
        for (Event event : events) {
          batchProducer.appendStream(
              topic,
              key,
              ++version,
              event.getPayload(),
              event.getType(),
              event.getSchemaVersion(),
              event.getMetadata());
        }
      } catch (RuntimeException e) {
        try {
          batchProducer.abortTransaction();
        } catch (RuntimeException abort) {
          e.addSuppressed(abort);
        }
        throw e;
      }
      try {
        batchProducer.commitTransaction();
      } catch (CursusConnectionException e) {
        batchProducer.commitTransaction();
      }
    }
  }

  public AppendResult appendEnvelope(String key, long expectedVersion, EventEnvelope source) {
    if (source.aggregateId() != null
        && !source.aggregateId().isBlank()
        && !source.aggregateId().equals(key)) {
      throw new IllegalArgumentException("event aggregate id does not match stream key");
    }
    if (source.aggregateVersion() != 0 && source.aggregateVersion() != expectedVersion + 1) {
      throw new IllegalArgumentException("event aggregate version does not match expected version");
    }
    EventEnvelope event =
        new EventEnvelope(
            source.eventId(),
            source.eventType(),
            source.schemaVersion(),
            source.aggregateType(),
            source.aggregateId() == null || source.aggregateId().isBlank()
                ? key
                : source.aggregateId(),
            expectedVersion + 1,
            source.occurredAt(),
            source.correlationId(),
            source.associationKey(),
            source.causationId(),
            source.payload());
    return appendExpected(key, expectedVersion, event.toEvent());
  }

  public List<EventEnvelope> readEnvelopes(String key) {
    return readStream(key).getEvents().stream().map(EventEnvelope::fromStreamEvent).toList();
  }

  private AppendResult parseAppendResponse(String resp) {
    if (!resp.startsWith("OK")) {
      throw new CursusException("append: unexpected response: " + resp);
    }
    Long version = null;
    Long offset = null;
    Integer partition = null;
    for (String part : resp.split("\\s+")) {
      String[] kv = part.split("=", 2);
      if (kv.length != 2) continue;
      switch (kv[0]) {
        case "version" -> version = Long.parseLong(kv[1]);
        case "offset" -> offset = Long.parseLong(kv[1]);
        case "partition" -> partition = Integer.parseInt(kv[1]);
        default -> {}
      }
    }
    if (version == null || offset == null || partition == null) {
      throw new CursusException("append: missing fields in response: " + resp);
    }
    return new AppendResult(version, offset, partition);
  }

  public synchronized StreamData readStream(String key) {
    return readStream(key, 0);
  }

  public synchronized StreamData readStream(String key, long fromVersion) {
    String lastError = "read stream failed";
    for (int attempt = 0; attempt <= 6; attempt++) {
      try {
        try {
          return readStreamOnce(key, fromVersion, true);
        } catch (CursusException e) {
          if (!e.getMessage().contains("event_exceeds_page_budget")) throw e;
          // Older readers could receive one larger response.
          return readStreamOnce(key, fromVersion, false);
        }
      } catch (CursusException e) {
        lastError = e.getMessage();
        String leader = leaderFromError(lastError);
        if (leader != null && attempt < 6) {
          switchAddr(leader);
          continue;
        }
        if (isRetryableTopicError(lastError) && attempt < 6) {
          resetSocket();
          sleepBackoff(attempt);
          continue;
        }
        throw e;
      } catch (Exception e) {
        resetSocket();
        throw new CursusConnectionException("readStream failed", e);
      }
    }
    throw new CursusException("readStream: " + lastError);
  }

  private StreamData readStreamOnce(String key, long fromVersion, boolean paged) throws Exception {
    List<StreamEvent> events = new ArrayList<>();
    Snapshot snapshot = null;
    Long throughVersion = null;
    String replayIdentity = "";
    long next = Math.max(1, fromVersion);
    for (int page = 0; page < 1_000_000; page++) {
      String command = "READ_STREAM topic=" + topic + " key=" + key;
      if (paged) command += " max_events=256 max_bytes=8388608";
      if (page > 0 || fromVersion > 0) command += " from_version=" + next;
      if (throughVersion != null) command += " through_version=" + throughVersion;
      if (!replayIdentity.isEmpty()) command += " replay_identity=" + replayIdentity;
      StreamPage response = readStreamPage(command);
      if (page == 0) {
        throughVersion = response.streamVersion();
        replayIdentity = response.replayIdentity();
        snapshot = response.snapshot();
        if (snapshot != null) next = Math.max(next, snapshot.getVersion() + 1);
      } else if (response.snapshot() != null
          || (!replayIdentity.isEmpty() && !replayIdentity.equals(response.replayIdentity()))
          || (throughVersion != null && !throughVersion.equals(response.streamVersion()))) {
        throw new CursusException("readStream: replay boundary changed at version " + next);
      }
      for (StreamEvent event : response.events()) {
        if (event.getVersion() != next || (throughVersion != null && next > throughVersion)) {
          throw new CursusException("readStream: noncontiguous stream at version " + next);
        }
        events.add(event);
        next++;
      }
      if (!response.hasMore()) {
        if (throughVersion != null && next <= throughVersion) {
          throw new CursusException("readStream: incomplete stream at version " + next);
        }
        return new StreamData(snapshot, events);
      }
      if (response.events().isEmpty() || response.nextVersion() != next) {
        throw new CursusException("readStream: invalid stream page cursor");
      }
    }
    throw new CursusException("readStream: stream page limit exceeded");
  }

  private record StreamPage(
      Snapshot snapshot,
      List<StreamEvent> events,
      Long streamVersion,
      String replayIdentity,
      boolean hasMore,
      long nextVersion) {}

  private StreamPage readStreamPage(String cmd) throws Exception {
    List<byte[]> responses = getConnection().readStream(cmd);
    if (responses.isEmpty()) throw new CursusException("readStream: empty response");
    byte[] envData = responses.get(0);
    JsonNode envelope;
    try {
      envelope = MAPPER.readTree(envData);
    } catch (Exception e) {
      throw new CursusException("readStream: " + new String(envData, StandardCharsets.UTF_8), e);
    }
    String status = envelope.path("status").asText();
    if ("ERROR".equals(status)) {
      throw new CursusException(
          "readStream: " + envelope.path("error").asText("read stream failed"));
    }
    if (!"OK".equals(status)) {
      throw new CursusException("readStream: unexpected status: " + status);
    }

    Snapshot snapshot = null;
    JsonNode snapNode = envelope.get("snapshot");
    if (snapNode != null && !snapNode.isNull()) {
      snapshot = new Snapshot(snapNode.get("version").asLong(), snapNode.get("payload").asText());
    }

    if (responses.size() != 2) {
      throw new CursusException("readStream: missing Wire v2 batch response");
    }
    byte[] batchData = responses.get(1);
    List<StreamEvent> events = new ArrayList<>();
    if (batchData.length > 0) {
      List<CursusMessage> messages = ProtocolDecoder.decodeBatchMessages(batchData);
      for (CursusMessage m : messages) {
        events.add(
            new StreamEvent(
                m.getAggregateVersion(), m.getOffset(),
                m.getEventType(), (int) m.getSchemaVersion(),
                m.getPayload(), m.getMetadata()));
      }
    }

    if (envelope.has("count") && envelope.path("count").asInt() != events.size()) {
      throw new CursusException("readStream: stream page count mismatch");
    }
    return new StreamPage(
        snapshot,
        events,
        envelope.has("stream_version") ? envelope.path("stream_version").asLong() : null,
        envelope.path("replay_identity").asText(""),
        envelope.path("has_more").asBoolean(),
        envelope.path("next_version").asLong());
  }

  public synchronized void saveSnapshot(String key, long version, String payload) {
    try {
      String resp =
          sendCommand(
              "SAVE_SNAPSHOT topic="
                  + topic
                  + " key="
                  + key
                  + " version="
                  + version
                  + " message="
                  + payload);
      if (resp.startsWith("ERROR:")) {
        throw new CursusException("saveSnapshot: " + resp);
      }
      if (!resp.startsWith("OK")) {
        throw new CursusException("saveSnapshot: unexpected response: " + resp);
      }
    } catch (CursusException e) {
      throw e;
    } catch (Exception e) {
      resetSocket();
      throw new CursusConnectionException("saveSnapshot failed", e);
    }
  }

  public synchronized Snapshot readSnapshot(String key) {
    try {
      String resp = sendCommand("READ_SNAPSHOT topic=" + topic + " key=" + key);
      String snapshotJson = ProtocolDecoder.decodeSnapshotResponse(resp);
      if (snapshotJson == null) return null;
      JsonNode obj = MAPPER.readTree(snapshotJson);
      return new Snapshot(obj.get("version").asLong(), obj.get("payload").asText());
    } catch (CursusException e) {
      throw e;
    } catch (Exception e) {
      resetSocket();
      throw new CursusConnectionException("readSnapshot failed", e);
    }
  }

  public synchronized long streamVersion(String key) {
    try {
      String resp = sendCommand("STREAM_VERSION topic=" + topic + " key=" + key);
      return ProtocolDecoder.decodeVersionResponse(resp);
    } catch (CursusException e) {
      throw e;
    } catch (NumberFormatException e) {
      throw new CursusException("streamVersion: invalid response");
    } catch (Exception e) {
      resetSocket();
      throw new CursusConnectionException("streamVersion failed", e);
    }
  }

  private static void sleepBackoff(int attempt) {
    try {
      Thread.sleep(Math.min(50L * (attempt + 1), 500L));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new CursusConnectionException("Interrupted during event store retry", e);
    }
  }

  @Override
  public synchronized void close() {
    resetSocket();
  }
}
