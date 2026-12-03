FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu

USER root
RUN python3 -m pip install --no-cache-dir --only-binary=:all: numpy==1.26.4 pandas==2.2.3
# Ivy cache for spark-submit --packages (Kafka, Hudi, S3A jars). docker-compose.yml mounts the
# spark-ivy volume here; creating the folder owned by spark makes the new volume writable.
RUN mkdir -p /tmp/.ivy2 && chown -R spark:spark /tmp/.ivy2
# Output files of the jobs (pipeline_loop detections), readable by spark only.
RUN install -d -m 0700 -o spark -g spark /var/lib/tracelake
USER spark
