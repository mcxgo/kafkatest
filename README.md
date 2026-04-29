# KafkaTest

Kafka 消息消费服务，提供 RESTful API 查看消息内容。

## 功能特性

- 消费 Kafka 消息并解析内容
- 提供 GET 接口查看消息
- 内存存储最近 100 条消息
- 支持清空消息队列

## API 接口

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/messages` | 获取所有消息 |
| GET | `/api/messages/recent?count=10` | 获取最近 N 条消息 |
| GET | `/api/messages/latest` | 获取最新一条消息 |
| GET | `/api/messages/count` | 获取消息数量 |
| DELETE | `/api/messages` | 清空消息队列 |

## 配置

在 `src/main/resources/application.properties` 中修改：

```properties
# Kafka 地址
spring.kafka.bootstrap-servers=localhost:9092

# 消费组 ID
spring.kafka.consumer.group-id=my-consumer-group

# 监听的主题
kafka.topic=test-topic

# 服务器端口
server.port=8080
```

## 运行

```bash
# 打包
mvn clean package

# 运行
java -jar target/kafkatest-1.0.0.jar
```

## 测试

```bash
# 查看所有消息
curl http://localhost:8080/api/messages

# 查看最新消息
curl http://localhost:8080/api/messages/latest

# 查看最近 5 条
curl http://localhost:8080/api/messages/recent?count=5
```

## 依赖

- Spring Boot 3.2.0
- Spring Kafka
- Java 17+
