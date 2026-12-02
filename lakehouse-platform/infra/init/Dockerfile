# Tiny one-shot image that prepares security material before the stack starts:
#   * an internal CA + TLS certificate for Trino (clients verify against ca.pem)
#   * Trino's bcrypt password file, built from the passwords in .env
FROM python:3.12-slim
RUN pip install --no-cache-dir bcrypt==4.3.0 cryptography==46.0.3
COPY platform_init.py /opt/platform_init.py
ENTRYPOINT ["python", "/opt/platform_init.py"]
