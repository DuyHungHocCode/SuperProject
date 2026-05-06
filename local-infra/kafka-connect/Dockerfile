# ==========================================================================
# Kafka Connect image = Debezium Connect (ships with Debezium Oracle + JDBC)
# + Confluent S3 Sink connector. Single plugin path: /kafka/connect.
# ==========================================================================
ARG DEBEZIUM_VERSION=2.7.3.Final
FROM quay.io/debezium/connect:${DEBEZIUM_VERSION}

ARG CONFLUENT_S3_SINK_VERSION=10.5.18

USER root

RUN mkdir -p /kafka/connect/confluentinc-kafka-connect-s3 && \
    curl -fsSL -o /tmp/s3-sink.zip \
      "https://d1i4a15mxbxib1.cloudfront.net/api/plugins/confluentinc/kafka-connect-s3/versions/${CONFLUENT_S3_SINK_VERSION}/confluentinc-kafka-connect-s3-${CONFLUENT_S3_SINK_VERSION}.zip" && \
    unzip -q /tmp/s3-sink.zip -d /tmp/s3-sink && \
    cp -r /tmp/s3-sink/*/lib/* /kafka/connect/confluentinc-kafka-connect-s3/ && \
    rm -rf /tmp/s3-sink /tmp/s3-sink.zip

USER kafka
