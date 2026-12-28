ARG LEGIO_BASE=legio-server:latest
FROM ${LEGIO_BASE}
USER 0:0
RUN apt-get update && apt-get install -y --no-install-recommends iptables libfaketime \
    && ln -s /usr/lib/*/faketime/libfaketimeMT.so.1 /opt/faketime.so \
    && rm -rf /var/lib/apt/lists/*
USER 1000:1000
ENV LD_PRELOAD=/opt/faketime.so FAKETIME_DONT_FAKE_MONOTONIC=1 FAKETIME_NO_CACHE=1 FAKETIME_TIMESTAMP_FILE=/tmp/offset
RUN echo +0 > /tmp/offset
