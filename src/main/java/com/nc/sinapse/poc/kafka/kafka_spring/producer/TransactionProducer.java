package com.nc.sinapse.poc.kafka.kafka_spring.producer;

import com.nc.sinapse.poc.kafka.kafka_spring.model.Transaction;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Random;

/**
 * Automatically sends a random transaction every 2 seconds.
 * This simulates a real payment stream so the frontend
 * always has something to display without manual triggering.
 */
@Component
public class TransactionProducer {

    private static final String TOPIC = "transactions";

    private final KafkaTemplate<String, Transaction> kafkaTemplate;
    private final Random random = new Random();

    // Sample accounts for realistic-looking transactions
    private final List<String> accounts = List.of(
            "ACC001", "ACC002", "ACC003", "ACC004",
            "ACC005", "ACC006", "ACC007", "ACC008"
    );

    public TransactionProducer(KafkaTemplate<String, Transaction> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    private int partitionFor(String currency) {
        return switch (currency) {
            case "EUR" -> 0;
            case "USD" -> 1;
            case null, default -> 2;
        };
    }

    @Scheduled(fixedDelay = 2000)
    public void sendRandomTransaction() {
        Transaction tx = generateRandom();
        int partition = partitionFor(tx.getCurrency());
        kafkaTemplate.send(new ProducerRecord<>("transactions", partition, tx.getId(), tx));
        System.out.printf("[PRODUCER] Sent → %s | partition=%d%n", tx.getId(), partition);
    }


    // Fires every 2 seconds automatically
    /*@Scheduled(fixedDelay = 2000)
    public void sendRandomTransaction() {
        Transaction tx = generateRandom();
        kafkaTemplate.send(TOPIC, tx.getId(), tx);
        System.out.printf("[PRODUCER] Sent → %s | %.2f %s%n",
                tx.getId(), tx.getAmount(), tx.getCurrency());
    }*/

    // Also allows manual sending via the REST controller
    public void send(Transaction tx) {
        kafkaTemplate.send(TOPIC, tx.getId(), tx);
    }

    private Transaction generateRandom() {
        String[] currencies = {"EUR", "USD", null};
        String currency = currencies[new java.util.Random().nextInt(currencies.length)];

        String from = accounts.get(random.nextInt(accounts.size()));
        String to;
        do { to = accounts.get(random.nextInt(accounts.size())); } while (to.equals(from));
        double amount;
        String sender = from;
        int roll = random.nextInt(100);
        if (roll < 5) {
            sender = null;           // invalid transaction
            amount = 5000 + random.nextDouble() * 5000;
        } else if (roll < 25) {
            amount = 10001 + random.nextDouble() * 40000; // suspicious
        } else {
            amount = 10 + random.nextDouble() * 2000;     // normal
        }

        return new Transaction(sender, to, Math.round(amount * 100.0) / 100.0, currency, TOPIC, "fraud-detection-group");
    }

}