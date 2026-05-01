FROM openjdk:11-jre-slim
COPY target/sql2postgres-connector-1.0.0.jar /opt/kafka/libs/
# Add Kafka Connect base image or run as plugin in AKS