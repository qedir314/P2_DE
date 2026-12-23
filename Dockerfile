# Build the wheels in one stage, so the final image holds no build tools or source tree.
FROM python:3.12-slim AS build
WORKDIR /build
COPY pyproject.toml ./
COPY src ./src
# With Pandas, for the verify service.
RUN pip wheel --no-cache-dir --wheel-dir /wheels ".[verify]"

FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN useradd --uid 10001 --create-home app
# The default paths, such as data/ and migrations/, are relative to this folder.
WORKDIR /app
RUN --mount=type=bind,from=build,source=/wheels,target=/wheels \
    pip install --no-cache-dir --no-index /wheels/*
COPY data ./data
COPY migrations ./migrations
COPY scripts/verify.py ./scripts/
# For the producer's replay file. A new named volume takes over this folder's owner.
RUN mkdir /data && chown app:app /data
USER app
ENTRYPOINT ["python", "-m", "traffic_pipeline.cli"]
