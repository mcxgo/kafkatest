package com.example.kafkatest;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/messages")
public class MessageController {

    @Autowired
    private KafkaConsumerService kafkaConsumerService;

    /**
     * GET /api/messages
     * 获取所有消息
     */
    @GetMapping
    public Map<String, Object> getAllMessages() {
        List<KafkaConsumerService.KafkaMessage> messages = kafkaConsumerService.getAllMessages();
        Map<String, Object> response = new HashMap<>();
        response.put("count", messages.size());
        response.put("messages", messages);
        return response;
    }

    /**
     * GET /api/messages/recent?count=10
     * 获取最近 N 条消息
     */
    @GetMapping("/recent")
    public Map<String, Object> getRecentMessages(@RequestParam(defaultValue = "10") int count) {
        List<KafkaConsumerService.KafkaMessage> messages = kafkaConsumerService.getRecentMessages(count);
        Map<String, Object> response = new HashMap<>();
        response.put("count", messages.size());
        response.put("messages", messages);
        return response;
    }

    /**
     * GET /api/messages/latest
     * 获取最新一条消息
     */
    @GetMapping("/latest")
    public Map<String, Object> getLatestMessage() {
        List<KafkaConsumerService.KafkaMessage> messages = kafkaConsumerService.getRecentMessages(1);
        Map<String, Object> response = new HashMap<>();
        if (!messages.isEmpty()) {
            response.put("message", messages.get(0));
        } else {
            response.put("message", null);
        }
        return response;
    }

    /**
     * DELETE /api/messages
     * 清空消息队列
     */
    @DeleteMapping
    public Map<String, Object> clearMessages() {
        kafkaConsumerService.clearMessages();
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("message", "All messages cleared");
        return response;
    }

    /**
     * GET /api/messages/count
     * 获取当前消息数量
     */
    @GetMapping("/count")
    public Map<String, Object> getMessageCount() {
        Map<String, Object> response = new HashMap<>();
        response.put("count", kafkaConsumerService.getMessageCount());
        return response;
    }
}
