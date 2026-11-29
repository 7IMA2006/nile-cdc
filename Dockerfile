# Build verified by the CI container job; base image is not digest-pinned.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY nile_cdc ./nile_cdc
RUN pip install --no-cache-dir --no-deps . && useradd --uid 10001 --create-home runner
USER 10001
ENTRYPOINT ["python", "-m", "nile_cdc.demo"]
