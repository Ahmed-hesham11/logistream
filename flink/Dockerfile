FROM flink:1.19.1-scala_2.12-java11
RUN apt-get update && apt-get install -y python3 python3-pip curl && \
    pip3 install apache-flink==1.19.1 && \
    rm -rf /var/lib/apt/lists/*
RUN curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-3.2.0-1.19.jar \
      https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.2.0-1.19/flink-sql-connector-kafka-3.2.0-1.19.jar && \
    curl -fsSL -o /opt/flink/lib/hadoop-client-api-3.2.1.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/3.2.1/hadoop-client-api-3.2.1.jar && \
    curl -fsSL -o /opt/flink/lib/hadoop-client-runtime-3.2.1.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.2.1/hadoop-client-runtime-3.2.1.jar
# Hadoop's FileSystem needs commons-logging, which the client jars do not bundle
RUN curl -fsSL -o /opt/flink/lib/commons-logging-1.2.jar \
      https://repo1.maven.org/maven2/commons-logging/commons-logging/1.2/commons-logging-1.2.jar
# Hadoop's FileSystem also needs htrace, which the client jars do not bundle
RUN curl -fsSL -o /opt/flink/lib/htrace-core4-4.1.0-incubating.jar \
      https://repo1.maven.org/maven2/org/apache/htrace/htrace-core4/4.1.0-incubating/htrace-core4-4.1.0-incubating.jar
RUN curl -fsSL -o /opt/flink/lib/flink-connector-jdbc-3.2.0-1.19.jar https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.2.0-1.19/flink-connector-jdbc-3.2.0-1.19.jar
RUN curl -fsSL -o /opt/flink/lib/postgresql-42.7.4.jar https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar
