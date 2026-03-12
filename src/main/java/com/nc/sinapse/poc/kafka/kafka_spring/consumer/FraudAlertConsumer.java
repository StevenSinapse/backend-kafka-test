package com.nc.sinapse.poc.kafka.kafka_spring.consumer;

import com.nc.sinapse.poc.kafka.kafka_spring.model.Transaction;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Consumes transactions from Kafka, classifies them,
 * then pushes all results to connected SSE clients (the React frontend).
 *
 * CopyOnWriteArrayList is used for the emitter list because
 * multiple threads can add/remove emitters concurrently.
 */
@Component
public class FraudAlertConsumer {

    private static final double THRESHOLD = 10_000.00;

    // Thread-safe list of active SSE connections (one per browser tab)
    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();
    private final List<Transaction> history = new ArrayList<>();
    private final Map<String, Acknowledgment> pendingAcks = new ConcurrentHashMap<>();


    /**
     * Called by the AlertController when a new browser connects.
     * Registers the emitter so this consumer can push to it.
     */
    public SseEmitter register() {
        SseEmitter emitter = new SseEmitter(0L);
        emitters.add(emitter);

        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(()    -> emitters.remove(emitter));
        emitter.onError(e       -> emitters.remove(emitter));

        return emitter;
    }

    /**
     * Spring Kafka calls this for every message on the "transactions" topic.
     * We classify the transaction and push it to all connected SSE clients.
     */
    @KafkaListener(topics = "transactions", groupId = "fraud-detection-group")
    public void consume(Transaction tx) {
        System.out.println("Transaction tx: + " + tx );

        if (tx.getFrom() == null || tx.getFrom().isBlank()) {
            tx.setStatus("INVALID");
        } else if (tx.getAmount() > THRESHOLD) {
            tx.setStatus("SUSPICIOUS");
        } else {
            tx.setStatus("OK");
        }
        history.add(tx);
        System.out.printf("[FRAUD] %s → %s | %.2f %s%n",
                tx.getStatus(), tx.getId(), tx.getAmount(), tx.getCurrency());

        classify(tx);
        pushToClients(tx);
    }

    private void pushToClients(Transaction tx) {
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event()
                        .name("transaction")  // JS listens for this event name
                        .data(tx));
            } catch (IOException e) {
                emitters.remove(emitter);
            }
        }
    }

    public List<Transaction> getHistory() {
        return history;
    }

    public List<Transaction> getTransactionByStatus(String status) {
        return history.stream().filter(x -> x.getStatus().equals(status)).toList();
    }

    @DltHandler
    public void handleDltTransaction(
            Transaction transaction, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        System.out.println("Topic = " + topic);
        System.out.println("Transaction = " + transaction);
    }

    @Autowired
    private KafkaTemplate<String, Transaction> kafkaTemplate;

    private void classify(Transaction tx) {
        if (tx.getFrom() == null || tx.getFrom().isBlank()) {
            tx.setStatus("INVALID");
            kafkaTemplate.send("transactions.DLT", tx.getId(), tx); // ← route to DLT
        } else if (tx.getAmount() > THRESHOLD) {
            tx.setStatus("SUSPICIOUS");
        } else {
            tx.setStatus("OK");
        }
    }

    private final Map<Integer, Long> partitionCounts = new ConcurrentHashMap<>();

    /*@KafkaListener(topics = "transactions", groupId = "fraud-detection-group")
    public void consume(ConsumerRecord<String, Transaction> record) {
        System.out.println("ConsumerRecord: + " + record );
            int partition = record.partition();
            Transaction tx = record.value();
            partitionCounts.merge(partition, 1L, Long::sum);
            classify(tx);
            pushToClients(tx);
    }*/

    public Map<Integer, Long> getPartitionCounts() { return partitionCounts; }

    public boolean acknowledge(String txId) {
        Acknowledgment ack = pendingAcks.remove(txId);
        if (ack != null) {
            ack.acknowledge();
            System.out.printf("[CONSUMER] Acknowledged: %s%n", txId);
            return true;
        }
        return false;
    }

}