# Built from the Linux release packages, named wvlet-cli-<amd64|arm64>.tar.gz in the build context.
# No step runs on the target platform, so one machine builds the image for both
ARG BASE=debian:trixie-slim

FROM --platform=$BUILDPLATFORM ${BASE} AS unpack
ARG TARGETARCH
ADD wvlet-cli-${TARGETARCH}.tar.gz /unpack/
# The image sets JAVA_OPTS, so every command runs on the JVM
RUN mv /unpack/wvlet-cli-* /opt/wvlet \
  && rm -f /opt/wvlet/runtime/bin/wvlet-native \
  && useradd --uid 1000 --user-group --create-home wvlet \
  && mkdir /work

FROM ${BASE}
COPY --from=unpack /etc/passwd /etc/group /etc/
COPY --from=unpack --chown=1000:1000 /home/wvlet /home/wvlet
COPY --from=unpack --chown=1000:1000 /work /work
COPY --from=unpack /opt/wvlet /opt/wvlet
# The JVM takes a quarter of the container's memory otherwise. Pods get a new IP address when they
# restart, which the JVM would look up again only after 30 seconds
ENV PATH=/opt/wvlet/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
  JAVA_OPTS="-XX:MaxRAMPercentage=75 -Dsun.net.inetaddr.ttl=5"
LABEL org.opencontainers.image.source=https://github.com/wvlet/wvlet \
  org.opencontainers.image.licenses=Apache-2.0
USER 1000:1000
WORKDIR /work
ENTRYPOINT ["wvlet"]
