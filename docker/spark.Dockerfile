# Spark for Stage 2 (#59): the official image + pytest + our defaults.
# Runs in Docker because native Spark on Windows needs Hadoop's winutils binaries.
FROM apache/spark:4.2.1-scala2.13-java17-python3-ubuntu

USER root
# py4j's zip name carries its version: link it to a fixed name for PYTHONPATH.
# The `test` fails the build if a new base image has zero or several py4j zips.
# pandas + pyarrow + protobuf: the scoring job keeps rule state with transformWithStateInPandas (#73)
RUN pip install --no-cache-dir pytest==8.4.2 pandas==2.3.3 pyarrow==21.0.0 protobuf==6.33.5 \
 && set -- /opt/spark/python/lib/py4j-*-src.zip && test $# -eq 1 && test -f "$1" \
 && ln -s "$1" /opt/spark/python/lib/py4j-src.zip
COPY spark-defaults.conf log4j2.properties /opt/spark/conf/
USER spark

# TZ=UTC: Python's datetimes (collect(), tests) match Spark's UTC session time zone (#33)
ENV PATH=/opt/spark/bin:$PATH \
    PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=UTC
