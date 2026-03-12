package com.nc.sinapse.poc.kafka.kafka_spring.model;

import java.time.Instant;
import java.util.UUID;

public class Transaction {
    private String id;
    private String from;
    private String to;
    private double amount;
    private String currency;
    private String status;
    private Instant timestamp;
    private String topic;
    private String groupId;

    public Transaction() {}

    public Transaction(String from, String to, double amount, String currency, String topic, String groupId) {
        this.id        = UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        this.from      = from;
        this.to        = to;
        this.amount    = amount;
        this.currency  = currency;
        this.timestamp = Instant.now();
        this.topic = topic;
        this.groupId = groupId;
    }

    public String getId()                       { return id; }
    public void setId(String id)                { this.id = id; }
    public String getFrom()                     { return from; }
    public void setFrom(String from)            { this.from = from; }
    public String getTo()                       { return to; }
    public void setTo(String to)                { this.to = to; }
    public double getAmount()                   { return amount; }
    public void setAmount(double amount)        { this.amount = amount; }
    public String getCurrency()                 { return currency; }
    public void setCurrency(String currency)    { this.currency = currency; }
    public String getStatus()                   { return status; }
    public void setStatus(String status)        { this.status = status; }
    public Instant getTimestamp()               { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }
    public String getTopic()                    { return topic; }
    public void setTopic(String topic)          { this.topic = topic; }
    public String getGroupId()                  { return groupId; }
    public void setGroupId(String groupId)      { this.groupId = groupId; }

}