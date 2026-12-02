FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu

USER root
RUN python3 -m pip install --no-cache-dir --only-binary=:all: numpy==1.26.4 pandas==2.2.3
USER spark
