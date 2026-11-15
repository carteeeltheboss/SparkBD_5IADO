FROM confluentinc/cp-kafka-connect:7.7.1

ARG FILEPULSE_VERSION=2.18.0
USER root
RUN curl -fsSL \
      "https://github.com/streamthoughts/kafka-connect-file-pulse/releases/download/v${FILEPULSE_VERSION}/streamthoughts-kafka-connect-file-pulse-${FILEPULSE_VERSION}.zip" \
      -o /tmp/filepulse.zip \
    && confluent-hub install --no-prompt /tmp/filepulse.zip \
    && rm /tmp/filepulse.zip
USER appuser
