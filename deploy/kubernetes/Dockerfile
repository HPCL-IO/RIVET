FROM python:3.12-slim
WORKDIR /app
COPY controller.py /app/controller.py
USER 65532:65532
ENTRYPOINT ["python", "-B", "-u", "/app/controller.py"]
