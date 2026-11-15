FROM spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
RUN pip3 install --no-cache-dir numpy==1.26.4
USER spark
