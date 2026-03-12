package com.nc.sinapse.poc.kafka.kafka_spring.controller;

import com.nc.sinapse.poc.kafka.kafka_spring.consumer.DltConsumer;
import com.nc.sinapse.poc.kafka.kafka_spring.consumer.FraudAlertConsumer;
import com.nc.sinapse.poc.kafka.kafka_spring.model.Transaction;
import com.nc.sinapse.poc.kafka.kafka_spring.producer.TransactionProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;
import java.util.Map;

/**
 * REST controller exposing two endpoints:
 *
 *  GET  /api/alerts       — SSE stream: browser subscribes here to receive live events
 *  POST /api/transactions — manually send a custom transaction (for testing)
 */
@RestController
@RequestMapping("/api")
@CrossOrigin(origins = "http://localhost:5173") // Allow React dev server
public class AlertController {

    private final FraudAlertConsumer consumer;
    private final TransactionProducer producer;
    private final DltConsumer dltConsumer;

    public AlertController(FraudAlertConsumer consumer, TransactionProducer producer, DltConsumer dltConsumer) {
        this.consumer = consumer;
        this.producer = producer;
        this.dltConsumer = dltConsumer;
    }

    /**
     * SSE endpoint — browser connects here once and receives a stream of events.
     * MediaType.TEXT_EVENT_STREAM_VALUE is required for SSE.
     */
    @GetMapping(value = "/alerts", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamAlerts() {
        return consumer.register();
    }

    /**
     * Optional: manually trigger a specific transaction via POST.
     * Useful for testing edge cases from the frontend.
     */
    @PostMapping("/transactions")
    public void sendTransaction(@RequestBody Transaction tx) {
        producer.send(tx);
    }

    @GetMapping("/history")
    public List<Transaction> getHistory(@RequestBody Transaction tx) {
        return consumer.getHistory();
    }

    @GetMapping("/getTransactionByStatus")
    public List<Transaction> getTransactionByStatus(@RequestParam String status) {
        return consumer.getTransactionByStatus(status);
    }

    @GetMapping(value = "/alerts/dlt", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamDlt() {
        return dltConsumer.register();
    }

    @GetMapping("/transactions/dlt")
    public List<Transaction> getDltTransactions() {
        return dltConsumer.getMessages();
    }

    @PostMapping("/transactions/trigger-dlt")
    public void triggerDlt() {
        Transaction tx = new Transaction(null, "ACC999", 5000.00, "EUR", "", "");
        producer.send(tx);
        System.out.println("[TEST] Triggered invalid transaction → DLT");
        System.out.println(tx);
    }

    @GetMapping("/stats/partitions")
    public Map<Integer, Long> getPartitionStats() {
        return consumer.getPartitionCounts();
    }

    @PostMapping("/transactions/{id}/acknowledge")
    public ResponseEntity<?> acknowledge(@PathVariable String id) {
        boolean ok = consumer.acknowledge(id);
        return ok
                ? ResponseEntity.ok(Map.of("acknowledged", id))
                : ResponseEntity.notFound().build();
    }

}