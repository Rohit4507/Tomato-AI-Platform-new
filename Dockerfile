FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY tomato ./tomato
ENV SERVICE_ROLE=all
EXPOSE 8080
# uvloop + httptools (pujari-style hot-path tuning): C event loop / HTTP parser
# instead of asyncio+h11. Local `uvicorn tomato.main:app` keeps defaults.
CMD ["sh", "-c", "uvicorn tomato.main:app --host 0.0.0.0 --port ${PORT:-8080} --loop uvloop --http httptools"]
