import { check } from "k6";
import {
  Writer,
  SchemaRegistry,
  SCHEMA_TYPE_JSON,
} from "k6/x/kafka";

// KAFKA_BROKERS is set in load-test-cm.yaml; it points to the edge broker so raw events stay on the Pi
const bootstrapServers = (__ENV.KAFKA_BROKERS || "kafka-edge.kafka-edge.svc.cluster.local:9092").split(",");
const kafkaTopic = "my-topic";

export const options = {
  vus: 5,
  duration: "10m",
};

const writer = new Writer({
  brokers: bootstrapServers,
  topic: kafkaTopic,
  autoCreateTopic: true,
});

const schemaRegistry = new SchemaRegistry();

function getRandomInt(max = 1000) {
  return Math.floor(Math.random() * max + 1);
}

export default function () {
  const correlationId = "test-id-" + getRandomInt();

  const messages = [
    {
      key: schemaRegistry.serialize({
        data: {
          correlationId: correlationId,
        },
        schemaType: SCHEMA_TYPE_JSON,
      }),
      value: schemaRegistry.serialize({
        data: {
          title: "Load Testing k6",
          message: "Hello World!",
        },
        schemaType: SCHEMA_TYPE_JSON,
      }),
    },
    {
      key: schemaRegistry.serialize({
        data: {
          correlationId: correlationId,
        },
        schemaType: SCHEMA_TYPE_JSON,
      }),
      value: schemaRegistry.serialize({
        data: {
          title: "Load Testing k6",
          message: "Hey World!",
        },
        schemaType: SCHEMA_TYPE_JSON,
      }),
    },
  ];

  const error = writer.produce({ messages: messages });

  const isSent = check(error, {
    "is sent": (err) => err === undefined,
  });

  if (isSent) {
    console.log(
      `[VU ${__VU} | Iter ${__ITER}] Sent ${messages.length} messages to "${kafkaTopic}" (${correlationId})`
    );
  }
}

export function teardown(data) {
  writer.close();
}
