# Spark 4.0.5 + the few Python packages our Spark jobs and Spark tests need (#64, #70).
FROM apache/spark:4.0.5-scala2.13-java17-python3-ubuntu

USER root
# pandas + pyarrow: applyInPandasWithState (2.05). xgboost-cpu: the model (2.09), CPU-only build (no 200 MB CUDA libs)
RUN pip install --no-cache-dir pytest==8.4.2 numpy==1.26.4 pandas==2.2.3 pyarrow==17.0.0 xgboost-cpu==2.1.3
USER spark

# pyspark ships inside the image (not pip): make it importable for plain `python3 -m pytest`.
# /app = the mounted repo (jobs import streaming/). py4j version is tied to Spark 4.0.5: update both together.
ENV PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip
