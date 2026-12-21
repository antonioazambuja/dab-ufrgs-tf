FROM --platform=linux/arm64 flink:1.19.1-scala_2.12-java11
COPY target/kafka-filter-job-1.0-SNAPSHOT.jar /opt/flink/usrlib/kafka-filter-job.jar