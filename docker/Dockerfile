FROM python:3.12-slim
WORKDIR /opt/faultline
COPY packages ./packages
COPY contracts ./contracts
RUN pip install --no-cache-dir ./packages/core ./packages/ingest
ENTRYPOINT ["fl-ingest"]
CMD ["status"]
