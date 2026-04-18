FROM quay.io/astronomer/astro-runtime:11.0.0

# ── OS packages ───────────────────────────────────────────────────────────────
USER root
RUN apt-get update && apt-get install -y \
    git \
    curl \
    awscli \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# ── DBT project ───────────────────────────────────────────────────────────────
# Copy DBT models into the image so BashOperator can run dbt commands
COPY dbt-models/ /usr/local/airflow/dbt-models/

# ── SODA checks ───────────────────────────────────────────────────────────────
COPY soda/ /usr/local/airflow/soda/

USER astro
