# Image for the quota app, the load clients, the scenario driver and the
# verifier/migrator CLI. Build context is the repository root (/workspace) so
# the checked-out `limits` package is copied verbatim together with qm/.
FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    PIP_NO_CACHE_DIR=1

RUN pip install --no-cache-dir 'redis>=5,<6' 'deprecated>=1.2' 'packaging>=21' 'typing_extensions'

COPY limits /app/limits
# The source checkout ships only limits/_version.pyi (version is generated at
# build time by hatch-vcs); provide a runtime version marker for source runs.
RUN printf '__version__ = "4.4.0+quota-migration"\n' > /app/limits/_version.py

COPY quota_migration/qm /app/qm

WORKDIR /app
EXPOSE 8080

# Default command runs the collection API; other services override CMD.
CMD ["python", "-m", "qm.server"]
