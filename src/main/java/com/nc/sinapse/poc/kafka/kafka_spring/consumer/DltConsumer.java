package com.nc.sinapse.poc.kafka.kafka_spring.consumer;

import com.nc.sinapse.poc.kafka.kafka_spring.model.Transaction;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Component
public class DltConsumer {

    private final List<Transaction> dltMessages = new CopyOnWriteArrayList<>();
    private final List<SseEmitter> emitters    = new CopyOnWriteArrayList<>();

    @KafkaListener(topics = "transactions.DLT", groupId = "dlt-group")
    public void consume(Transaction tx) {
        System.out.printf("[DLT] Received invalid transaction: %s%n", tx.getId());
        dltMessages.add(tx);
        pushToClients(tx);
    }

    public SseEmitter register() {
        SseEmitter emitter = new SseEmitter(0L);
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(()    -> emitters.remove(emitter));
        emitter.onError(e       -> emitters.remove(emitter));
        return emitter;
    }

    public List<Transaction> getMessages() { return dltMessages; }

    private void pushToClients(Transaction tx) {
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("dlt").data(tx));
            } catch (IOException e) {
                emitters.remove(emitter);
            }
        }
    }
}