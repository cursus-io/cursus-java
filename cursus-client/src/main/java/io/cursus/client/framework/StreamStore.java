package io.cursus.client.framework;

import io.cursus.client.eventstore.AppendResult;
import io.cursus.client.eventstore.Event;
import io.cursus.client.eventstore.StreamData;
import java.util.List;

public interface StreamStore {
  StreamData readStream(String key);

  AppendResult append(String key, long expectedVersion, Event event);

  default AppendResult appendExpected(String key, long currentVersion, Event event) {
    return append(key, currentVersion, event);
  }

  default void appendBatch(String key, long currentVersion, List<Event> events) {
    throw new IllegalArgumentException("saving multiple events requires atomic batch append");
  }
}
