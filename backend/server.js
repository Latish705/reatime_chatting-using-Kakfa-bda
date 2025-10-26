const express = require("express");
const { Server } = require("socket.io");
const http = require("http");
const cors = require("cors");
const { Kafka, logLevel } = require("kafkajs");

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "http://localhost:3000",
    methods: ["GET", "POST"],
  },
});

// Kafka configuration with advanced settings
const kafka = new Kafka({
  clientId: "chat-app",
  brokers: ["localhost:9094"],
  logLevel: logLevel.INFO,
  retry: {
    initialRetryTime: 100,
    retries: 8,
  },
});

// Create an admin instance to manage topics
const admin = kafka.admin();

// Configure producer with idempotence and compression
const producer = kafka.producer({
  maxInFlightRequests: 1,
  idempotent: true,
  transactionalId: "chat-producer-id",
  allowAutoTopicCreation: true,
});

// Configure consumer with explicit offset management
const consumer = kafka.consumer({
  groupId: "chat-group",
  maxInFlightRequests: 1,
  readUncommitted: false,
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
});

// Topic configuration
const topicConfig = {
  topic: "chat-messages",
  numPartitions: 3,
  replicationFactor: 1,
  configEntries: [
    {
      name: "cleanup.policy",
      value: "delete",
    },
    {
      name: "retention.ms",
      value: "604800000", // 7 days
    },
  ],
};

// Kafka setup with proper error handling
async function setupKafka() {
  try {
    // Connect all clients
    await admin.connect();
    await producer.connect();
    await consumer.connect();

    // Create topic with proper configuration
    const topics = await admin.listTopics();
    if (!topics.includes(topicConfig.topic)) {
      await admin.createTopics({
        topics: [topicConfig],
      });
      console.log("Topic created successfully");
    }

    // Subscribe to the topic
    await consumer.subscribe({
      topic: topicConfig.topic,
      fromBeginning: true,
    });

    // Start the consumer with batching
    await consumer.run({
      autoCommit: true,
      autoCommitInterval: 5000,
      autoCommitThreshold: 100,
      eachBatchAutoResolve: true,
      eachBatch: async ({ batch, resolveOffset, heartbeat }) => {
        for (let message of batch.messages) {
          const chatMessage = JSON.parse(message.value.toString());
          io.emit("message", chatMessage);
          await resolveOffset(message.offset);
          await heartbeat();
        }
      },
    });
  } catch (error) {
    console.error("Error setting up Kafka:", error);
    process.exit(1);
  }
}

// Start Kafka setup
setupKafka().catch(console.error);

// Socket.IO connection handling with enhanced error handling
io.on("connection", (socket) => {
  console.log("User connected:", socket.id);

  socket.on("send_message", async (data) => {
    try {
      // Use the user's socket ID as the partition key for message ordering
      const message = {
        key: socket.id,
        value: JSON.stringify({
          userId: socket.id,
          message: data.message,
          timestamp: new Date().toISOString(),
          messageId: `${socket.id}-${Date.now()}`, // Unique message ID
        }),
        headers: {
          "message-type": "chat",
          source: "web-client",
        },
      };

      // Produce message with transaction for exactly-once semantics
      const transaction = await producer.transaction();
      try {
        await transaction.send({
          topic: topicConfig.topic,
          messages: [message],
          acks: -1, // Wait for all replicas
          timeout: 30000,
        });
        await transaction.commit();
      } catch (error) {
        await transaction.abort();
        throw error;
      }
    } catch (error) {
      console.error("Error producing message:", error);
      socket.emit("error", { message: "Failed to send message" });
    }
  });

  socket.on("disconnect", () => {
    console.log("User disconnected:", socket.id);
  });
});

const PORT = process.env.PORT || 8000;
server.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});
