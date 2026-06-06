FROM flink:1.17.1-scala_2.12-java11

# Install Python3 and pip
RUN apt-get update -y && \
    apt-get install -y python3 python3-pip python3-dev wget && rm -rf /var/lib/apt/lists/*
RUN ln -sf /usr/bin/python3 /usr/bin/python

# Install PyFlink
COPY requirements.txt /opt/flink/requirements.txt
RUN pip3 install --default-timeout=1000 --no-cache-dir -r /opt/flink/requirements.txt

# Copy job script
COPY feature_pipeline.py /opt/flink/usrlib/feature_pipeline.py

# Download Kafka connector jar
RUN wget -q -P /opt/flink/lib/ https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/1.17.1/flink-sql-connector-kafka-1.17.1.jar
