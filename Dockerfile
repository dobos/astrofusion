# syntax=docker/dockerfile:1

# -----------------------------------------------------------------------------
# Stage 1: compile the local PyO3 extension for the runtime's CPython and libc.
# -----------------------------------------------------------------------------
FROM python:3.14-slim-trixie AS builder

COPY --from=rust:1-slim-trixie /usr/local/cargo/bin/ /usr/local/cargo/bin/
COPY --from=rust:1-slim-trixie /usr/local/rustup/ /usr/local/rustup/

ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH="/usr/local/cargo/bin:${PATH}"

ARG CARGO_BUILD_JOBS=2
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential pkg-config libssl-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN rustc --version && cargo --version && python -m pip install --no-cache-dir maturin==1.16.0
WORKDIR /build

COPY rust/Cargo.* rust/pyproject.toml ./
COPY rust/src/ ./src/
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    set -eu; \
    if [ ! -f Cargo.lock ]; then cargo generate-lockfile; fi; \
    maturin build --locked --release --interpreter python3.14 --compatibility linux --out /wheels

# ----------------------------------------------------------------
# Stage 2: install the Python dependencies and the compiled wheel.
# ----------------------------------------------------------------
FROM python:3.14-slim-trixie AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    libstdc++6 libgcc-s1 ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 flightlake

WORKDIR /app

COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY --from=builder /wheels/ /wheels/
RUN python -m pip install --no-cache-dir --no-index /wheels/*.whl \
    && python -m pip check && rm -rf /wheels

COPY py/ ./py/
COPY scripts/check_flight.py /app/py/check_flight.py

WORKDIR /app/py
USER flightlake

RUN python -c "import datafusion, datafusion_py_reader, pyarrow.flight, psycopg_pool; from flight_sql.proto import FlightSql_pb2"
EXPOSE 8815
CMD ["python", "-m", "main"]