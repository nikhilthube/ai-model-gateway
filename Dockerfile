FROM python:3.12-slim AS base
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 LITELLM_LOCAL_MODEL_COST_MAP=True
COPY requirements.txt requirements-test.txt ./
RUN --mount=type=secret,id=pip_ca \
    if [ -f /run/secrets/pip_ca ]; then export PIP_CERT=/run/secrets/pip_ca; fi \
    && pip install --no-cache-dir -r requirements.txt
COPY gateway gateway

FROM base AS test
RUN --mount=type=secret,id=pip_ca \
    --mount=type=bind,source=tests,target=/src/tests \
    --mount=type=bind,source=bench,target=/src/bench \
    if [ -f /run/secrets/pip_ca ]; then export PIP_CERT=/run/secrets/pip_ca; fi \
    && pip install --no-cache-dir -r requirements-test.txt \
    && cp -r /src/tests /src/bench /app/

FROM base AS runtime
USER 65532:65532
CMD ["uvicorn", "gateway.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
