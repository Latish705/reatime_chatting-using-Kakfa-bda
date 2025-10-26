# Real-time Chat Application with Kafka

This project demonstrates a scalable real-time chat application using Apache Kafka as the message broker, Node.js for the backend, and React for the frontend. The application showcases how Kafka can be used to build high-throughput, fault-tolerant real-time messaging systems.

## Architecture Overview

```mermaid
graph TD
    A[React Frontend] -->|Socket.IO| B[Node.js Backend]
    B -->|Produce| C[Kafka Broker]
    B -->|Consume| C
    C -->|Topic: chat-messages| D[(Message Store)]

    subgraph Kafka Cluster
        C
        D
    end
```

## Kafka Configuration Details

### Topic Configuration

- **Topic Name**: `chat-messages`
- **Partitions**: 3 (default)
- **Replication Factor**: 1 (for development, use 3 for production)
- **Cleanup Policy**: `delete` (messages retained for 7 days by default)

### Message Ordering Guarantees

We ensure message ordering through several mechanisms:

1. **Partition Key Strategy**:

   - Messages from the same user are sent to the same partition
   - Uses `userId` as the partition key
   - Ensures per-user message ordering

2. **Consumer Configuration**:
   ```javascript
   {
     groupId: 'chat-group',
     autoOffsetReset: 'earliest',
     enableAutoCommit: true
   }
   ```

### Kafka Consumer Groups

- Group ID: `chat-group`
- Consumer instances can be scaled horizontally
- Each consumer in the group gets a subset of partitions
- Automatic rebalancing on consumer join/leave

## Data Flow

1. **Message Production**:

   ```javascript
   await producer.send({
     topic: "chat-messages",
     messages: [
       {
         key: userId, // Ensures messages from same user go to same partition
         value: JSON.stringify({
           userId: socket.id,
           message: data.message,
           timestamp: new Date().toISOString(),
         }),
       },
     ],
   });
   ```

2. **Message Consumption**:
   ```javascript
   await consumer.run({
     eachMessage: async ({ topic, partition, message }) => {
       const chatMessage = JSON.parse(message.value.toString());
       io.emit("message", chatMessage);
     },
   });
   ```

## Fault Tolerance & High Availability

1. **Message Persistence**:

   - Messages are persisted to disk
   - Configurable retention period
   - Replication ensures no message loss

2. **Consumer Fault Tolerance**:
   - Automatic consumer group rebalancing
   - Offset management ensures no message loss
   - Failed consumers automatically detected

## UI/UX Improvements

### Chat Interface Features

1. **Message Bubbles**:

   - Different colors for sent/received messages
   - Timestamp display
   - Clean, modern design

2. **Real-time Updates**:
   - Instant message delivery
   - No page refresh needed
   - Smooth animations

### Styling Details

```css
/* Message Bubble Styling */
.message {
  margin-bottom: 10px;
  padding: 10px;
  border-radius: 5px;
  max-width: 80%;
}

.sent {
  background-color: #e3f2fd;
  margin-left: auto;
}

.received {
  background-color: #f5f5f5;
}
```

## Setup Instructions

1. **Start Kafka & Zookeeper**:

   ```bash
   docker-compose up -d
   ```

2. **Install Backend Dependencies**:

   ```bash
   cd backend
   npm install
   ```

3. **Install Frontend Dependencies**:

   ```bash
   cd frontend
   npm install
   ```

4. **Start the Backend**:

   ```bash
   cd backend
   npm start
   ```

5. **Start the Frontend**:
   ```bash
   cd frontend
   npm start
   ```

## Kafka Performance Optimization

1. **Producer Optimizations**:

   - Batch messages when possible
   - Use appropriate compression (snappy/gzip)
   - Configure proper `acks` level

2. **Consumer Optimizations**:
   - Batch processing of messages
   - Proper partition assignment
   - Efficient message deserialization

```javascript
// Producer Configuration
const producer = kafka.producer({
  allowAutoTopicCreation: true,
  transactionTimeout: 30000,
  compression: "snappy",
});

// Consumer Configuration
const consumer = kafka.consumer({
  groupId: "chat-group",
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
});
```

## Monitoring & Debugging

### Key Metrics to Monitor

1. **Producer Metrics**:

   - Message production rate
   - Batch size
   - Compression ratio

2. **Consumer Metrics**:

   - Consumer lag
   - Processing time
   - Offset commit rate

3. **Broker Metrics**:
   - Partition leadership
   - Message throughput
   - Disk usage

## Security Considerations

1. **Network Security**:

   - Use SSL/TLS for Kafka connections
   - Implement proper CORS policies
   - Secure WebSocket connections

2. **Message Security**:
   - Implement message validation
   - Sanitize user inputs
   - Consider message encryption

## Production Recommendations

1. **Kafka Setup**:

   - Use at least 3 brokers
   - Enable replication
   - Regular monitoring and maintenance

2. **Application Scaling**:
   - Horizontal scaling of consumers
   - Load balancing for WebSocket connections
   - Proper error handling and recovery

## Future Improvements

1. **Features**:

   - User authentication
   - Message persistence
   - Typing indicators
   - Read receipts

2. **Technical**:
   - Message compression
   - Better error handling
   - Performance monitoring
   - Dead letter queues

## Troubleshooting

Common issues and their solutions:

1. **Connection Issues**:

   - Check Kafka broker connectivity
   - Verify correct ports and hosts
   - Check network firewall settings

2. **Message Ordering Issues**:

   - Verify partition key strategy
   - Check consumer group configuration
   - Monitor consumer lag

3. **Performance Issues**:
   - Monitor batch sizes
   - Check consumer group lag
   - Verify resource utilization
