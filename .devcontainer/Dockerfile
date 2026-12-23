FROM docker.io/library/postgres:18-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential git ca-certificates postgresql-server-dev-18 libpq-dev clangd clang-format bear gnuplot-nox \
    && rm -rf /var/lib/apt/lists/*
