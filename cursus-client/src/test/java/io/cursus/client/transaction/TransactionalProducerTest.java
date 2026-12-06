package io.cursus.client.transaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.cursus.client.exception.CursusBrokerException;
import io.cursus.client.exception.CursusConnectionException;
import io.cursus.client.protocol.BrokerCommandClient;
import io.cursus.client.protocol.ProtocolDecoder;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import org.junit.jupiter.api.Test;

class TransactionalProducerTest {
  private static final String TX = "transactional_id=tx";
  private static final String EPOCH_ONE = TX + " producerId=p epoch=1";
  private static final String EPOCH_TWO = TX + " producerId=p epoch=2";
  private static final String INIT = "INIT_PRODUCER_ID " + TX;
  private static final String BEGIN = "BEGIN_TXN ";
  private static final String END = "END_TXN ";

  @Test
  void resolvesLostCommitBeforeRenewingTheEpoch() {
    String commit = END + EPOCH_ONE + " result=commit";
    var broker = new RecordingBroker(commit, new CursusConnectionException("acknowledgement lost"));
    var producer = new TransactionalProducer("tx", broker);
    producer.beginTransaction();
    assertThatThrownBy(producer::commitTransaction).isInstanceOf(CursusConnectionException.class);
    assertThatThrownBy(producer::abortTransaction).isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(producer::initProducerId).isInstanceOf(IllegalStateException.class);

    producer.beginTransaction();
    assertThat(broker.commands)
        .containsExactly(INIT, BEGIN + EPOCH_ONE, commit, commit, INIT, BEGIN + EPOCH_TWO);
  }

  @Test
  void resolvesLostBeginWithoutStagingRecordsOrFencingTheSession() {
    String begin = BEGIN + EPOCH_ONE;
    var broker = new RecordingBroker(begin, new CursusConnectionException("acknowledgement lost"));
    var producer = new TransactionalProducer("tx", broker);
    assertThatThrownBy(producer::beginTransaction).isInstanceOf(CursusConnectionException.class);
    assertThatThrownBy(() -> producer.publish("out", "record"))
        .isInstanceOf(IllegalStateException.class);

    producer.beginTransaction();
    assertThat(broker.commands)
        .containsExactly(INIT, begin, END + EPOCH_ONE + " result=abort", INIT, BEGIN + EPOCH_TWO);
  }

  @Test
  void abortsOnTheOriginalEpochAfterCommitIsRejectedWhileOpen() {
    String commit = END + EPOCH_ONE + " result=commit";
    String abort = END + EPOCH_ONE + " result=abort";
    for (String response :
        List.of("ERROR: offset_regression", "ERROR: transaction_commit_failed state=open")) {
      var rejection = ProtocolDecoder.errorFromResponse(response);
      var broker = new RecordingBroker(commit, rejection);
      var producer = new TransactionalProducer("tx", broker);
      producer.beginTransaction();
      assertThatThrownBy(producer::commitTransaction).isSameAs(rejection);

      producer.abortTransaction();
      producer.beginTransaction();
      assertThat(broker.commands)
          .containsExactly(INIT, BEGIN + EPOCH_ONE, commit, abort, INIT, BEGIN + EPOCH_TWO);
    }
  }

  @Test
  void surfacesSessionLossDuringReplayAndAllowsExplicitReinitialization() {
    String commit = END + EPOCH_ONE + " result=commit";
    for (String response :
        List.of("ERROR: producer_fenced current_epoch=2", "ERROR: transaction_not_found")) {
      var sessionLoss = ProtocolDecoder.errorFromResponse(response);
      var broker =
          new RecordingBroker(
              commit, new CursusConnectionException("acknowledgement lost"), sessionLoss);
      var producer = new TransactionalProducer("tx", broker);
      producer.beginTransaction();
      assertThatThrownBy(producer::commitTransaction).isInstanceOf(CursusConnectionException.class);
      assertThatThrownBy(producer::beginTransaction).isSameAs(sessionLoss);
      assertThat(broker.commands).containsExactly(INIT, BEGIN + EPOCH_ONE, commit, commit);

      producer.initProducerId();
      producer.beginTransaction();
      assertThat(broker.commands)
          .containsExactly(INIT, BEGIN + EPOCH_ONE, commit, commit, INIT, BEGIN + EPOCH_TWO);
    }
  }

  @Test
  void retriesCommitOnTheOriginalEpochAfterAnErrorWhileCommitting() {
    String commit = END + EPOCH_ONE + " result=commit";
    var broker =
        new RecordingBroker(
            commit,
            ProtocolDecoder.errorFromResponse("ERROR: transaction_commit_failed state=committing"));
    var producer = new TransactionalProducer("tx", broker);
    producer.beginTransaction();
    assertThatThrownBy(producer::commitTransaction).isInstanceOf(CursusBrokerException.class);
    assertThatThrownBy(producer::abortTransaction).isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(producer::initProducerId).isInstanceOf(IllegalStateException.class);

    producer.beginTransaction();
    assertThat(broker.commands)
        .containsExactly(INIT, BEGIN + EPOCH_ONE, commit, commit, INIT, BEGIN + EPOCH_TWO);
  }

  private static final class RecordingBroker extends BrokerCommandClient {
    private final List<String> commands = new ArrayList<>();
    private final String failureCommand;
    private final Queue<RuntimeException> failures;
    private int epoch;

    RecordingBroker(String failureCommand, RuntimeException... failures) {
      super(List.of("broker:9000"), 1000, 0, 0);
      this.failureCommand = failureCommand;
      this.failures = new ArrayDeque<>(List.of(failures));
    }

    @Override
    public String sendTransaction(String transactionalId, String command) {
      commands.add(command);
      if (command.equals(failureCommand) && !failures.isEmpty()) {
        throw failures.remove();
      }
      if (command.equals(INIT)) {
        return "OK " + TX + " producerId=p epoch=" + ++epoch;
      }
      return "OK";
    }
  }
}
