FROM soukpulse-spark:3.5.3

USER root
RUN pip3 install --no-cache-dir \
      apache-airflow==2.10.5 \
      pandas==2.1.4 \
      openpyxl==3.1.5 \
      great-expectations==1.3.8
USER spark
