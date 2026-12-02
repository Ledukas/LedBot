# Built on the Pi itself (arm64) by `docker compose up -d --build`; see DEPLOY.md.
# requirements.txt needs Python 3.12+, and pins audioop-lts for 3.13.
FROM python:3.13-slim-trixie

# The Pi's ledbot account, so files written to the mounted data/ directory
# stay owned by it on the host.
ARG UID=1000
ARG GID=1000
RUN groupadd --gid "$GID" ledbot \
    && useradd --uid "$UID" --gid "$GID" --no-create-home --shell /usr/sbin/nologin ledbot

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

# Not secrets: the token and the Google key are mounted as files (compose.yaml),
# never set here or in compose, where `docker inspect` would show them.
ENV PYTHONUNBUFFERED=1 \
    LEDBOT_DATA_DIR=/data

# /app stays root-owned and read-only to the bot, so a path that missed
# LEDBOT_DATA_DIR fails loudly instead of writing outside the mounted data.
USER ledbot
CMD ["python", "LedBotCode.py"]
