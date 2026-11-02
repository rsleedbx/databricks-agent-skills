# Streaming connectors: Kafka, RabbitMQ

Managed pull from a message bus into streaming tables. To read Kafka with full control, use Structured Streaming instead (**databricks-spark-structured-streaming**); for producers that push, **databricks-zerobus-ingest**. Sources with no managed connector (Amazon Kinesis, Google Pub/Sub, Apache Pulsar) stream with Structured Streaming or Lakeflow pipelines ([streaming connectors](https://docs.databricks.com/ingestion/lakeflow-connect/streaming-overview)).

How they differ from the SaaS steps in SKILL.md:

- **Continuous, not scheduled.** The docs examples set `continuous: true`; the Kafka limits page says workflow-based scheduling isn't supported. Don't create a Jobs `pipeline_task` for them.
- **`channel: PREVIEW` is required.** The docs' notebook says to leave the `channel` field as `PREVIEW`.
- **Serverless:** `serverless: true` in the examples; serverless compute must be on for the workspace.
- **Previews toggle:** a workspace admin turns the connector on first (Kafka).
- **Objects name topics or queues, not source tables:** Kafka uses `source_table: N/A` plus `connector_options.kafka_options.topics`; RabbitMQ uses `connector_options.rabbitmq_options.queue`, with no source fields. Each object is one streaming table.
- **Auth:** Kafka connections use username and password or a service credential (`kafka-connection`). RabbitMQ connections hold the broker endpoint and credentials. RabbitMQ delivery is at least once.

```yaml
resources:
  pipelines:
    kafka_pipeline:
      name: kafka-ingestion-pipeline
      serverless: true
      continuous: true
      channel: PREVIEW
      catalog: main
      schema: kafka_ingest
      ingestion_definition:
        connection_name: <kafka-connection>
        objects:
          - table:
              source_table: N/A
              destination_catalog: main
              destination_schema: kafka_ingest
              destination_table: user_events
              connector_options:
                kafka_options:
                  topics: [user-events, power-user-events]
```

- Key and value land as `BINARY` by default; the pipeline page has transformer examples for a STRING key and a JSON value with schema evolution.
- Routing records from one topic to several tables (fanout) is in Private Preview and needs a continuous pipeline.
