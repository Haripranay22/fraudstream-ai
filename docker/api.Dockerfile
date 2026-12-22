# The API (#125): only what api/ + explainer/ import. Same versions as requirements.txt.
FROM python:3.13-slim
RUN pip install --no-cache-dir fastapi==0.168.4 uvicorn==0.56.0 openai==3.60.0 \
      snowflake-connector-python==4.8.0 python-dotenv==1.1.1
ENV PYTHONPATH=/app PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER nobody
