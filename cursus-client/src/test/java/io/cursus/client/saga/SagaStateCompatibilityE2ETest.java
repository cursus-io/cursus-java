package io.cursus.client.saga;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "CURSUS_CONTRACTS_DIR", matches = ".+")
class SagaStateCompatibilityE2ETest {
  @Test
  void readsLegacyGoAndSharedStateFromTheBrokerFixture() throws Exception {
    var path =
        Path.of(System.getenv("CURSUS_CONTRACTS_DIR"), "fixtures", "saga-state-compatibility.json");
    ObjectMapper json = new ObjectMapper();
    var fixture = json.readTree(path.toFile());
    for (String name : new String[] {"legacy_go", "shared"}) {
      Map<String, Object> wire =
          json.convertValue(fixture.get(name).get("state"), new TypeReference<>() {});
      SagaState state = BrokerSagaRuntime.stateFromMap(wire);
      assertThat(state.getSagaId()).isEqualTo("order-17");
      assertThat(state.getData()).containsEntry("count", 2);
      assertThat(state.getEffects().get("stock").getCommandId()).isEqualTo("stable-stock-command");
      assertThat(state.getEffects().get("stock").getStatus()).isEqualTo(SagaState.PENDING);
    }
  }
}
