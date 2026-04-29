package com.example.kafkatest;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.ArrayList;
import java.util.List;
import java.util.Iterator;

@Service
public class KafkaConsumerService {

    // 存储最近的消息，最多保留 100 条
    private static final int MAX_MESSAGES = 100;
    private final ConcurrentLinkedQueue<KafkaMessage> messageQueue = new ConcurrentLinkedQueue<>();

    /**
     * Kafka 消息监听器
     * topic 可在 application.properties 中配置
     */
    @KafkaListener(topics = "${kafka.topic:test-topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(String message) {
        KafkaMessage kafkaMessage = new KafkaMessage(
            System.currentTimeMillis(),
            message
        );
        
        // 添加到队列
        messageQueue.offer(kafkaMessage);
        
        // 超过最大数量时移除最旧的消息
        while (messageQueue.size() > MAX_MESSAGES) {
            messageQueue.poll();
        }
        
        System.out.println("[KafkaConsumer] Received: " + message);
    }

    /**
     * 获取所有消息
     */
    public List<KafkaMessage> getAllMessages() {
        return new ArrayList<>(messageQueue);
    }

    /**
     * 获取最近 N 条消息
     */
    public List<KafkaMessage> getRecentMessages(int count) {
        List<KafkaMessage> all = new ArrayList<>(messageQueue);
        int size = all.size();
        if (count >= size) {
            return all;
        }
        return all.subList(size - count, size);
    }

    /**
     * 清空消息队列
     */
    public void clearMessages() {
        messageQueue.clear();
    }

    /**
     * 获取消息数量
     */
    public int getMessageCount() {
        return messageQueue.size();
    }

    /**
     * 消息对象
     */
    public static class KafkaMessage {
        private long timestamp;
        private String content;
        private String topic;
        private int partition;
        private long offset;

        public KafkaMessage() {}

        public KafkaMessage(long timestamp, String content) {
            this.timestamp = timestamp;
            this.content = content;
        }

        // Getters and Setters
        public long getTimestamp() { return timestamp; }
        public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
        public String getContent() { return content; }
        public void setContent(String content) { this.content = content; }
        public String getTopic() { return topic; }
        public void setTopic(String topic) { this.topic = topic; }
        public int getPartition() { return partition; }
        public void setPartition(int partition) { this.partition = partition; }
        public long getOffset() { return offset; }
        public void setOffset(long offset) { this.offset = offset; }
    }
}
