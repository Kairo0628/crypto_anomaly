FROM apache/kafka:4.3.2

WORKDIR /opt/kafka

COPY *.properties /opt/kafka/config/

RUN mkdir -p /opt/kafka/connect-plugins/jdbc && \
    chmod -R 777 /opt/kafka/connect-plugins

COPY /jdbc/*.jar /opt/kafka/connect-plugins/jdbc/
