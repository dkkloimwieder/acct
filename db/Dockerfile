FROM postgres:19

RUN apt-get update \
    && apt-get install -y --no-install-recommends postgresql-19-cron \
    && rm -rf /var/lib/apt/lists/*
