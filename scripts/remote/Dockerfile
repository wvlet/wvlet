FROM node:24-slim AS node
FROM eclipse-temurin:25-jdk
ARG CI_UID=1000
ARG CI_GID=1000
RUN apt-get update && apt-get install -y --no-install-recommends software-properties-common gpg-agent \
 && add-apt-repository -y ppa:git-core/ppa && apt-get update \
 && apt-get install -y --no-install-recommends git git-lfs curl ca-certificates zip unzip python3 clang procps jq eatmydata \
 && rm -rf /var/lib/apt/lists/*
COPY --from=node /usr/local/bin/node /usr/local/bin/node
RUN u=$(getent passwd $CI_UID | cut -d: -f1); if [ -n "$u" ]; then userdel "$u"; fi; \
    getent group $CI_GID >/dev/null || groupadd -g $CI_GID ci; \
    useradd -u $CI_UID -g $CI_GID -d /home/ci -M ci
USER ci
WORKDIR /work
