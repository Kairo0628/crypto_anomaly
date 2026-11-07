FROM apache/spark:4.1.3-scala2.13-java17-python3-ubuntu

USER root

WORKDIR /opt/spark

RUN apt-get update && \
    apt-get install -y --no-install-recommends python3-pip && \
    rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

RUN mkdir -p "${SPARK_HOME}/conf" && \
    mkdir -p "${SPARK_HOME}/jars/.ivy2/jars ${SPARK_HOME}/jars/.ivy2/cache" && \
    chmod -R 777 "${SPARK_HOME}/jars/.ivy2" && \
    echo "spark.jars.ivy ${SPARK_HOME}/jars/.ivy2" >> "${SPARK_HOME}/conf/spark-defaults.conf"

COPY . .
