# legio-server with what the network and clock faults of the load bench need (DockerMachines).
ARG LEGIO_BASE=legio-server:latest
FROM ${LEGIO_BASE}
USER 0:0
RUN apt-get update && apt-get install -y --no-install-recommends iptables libfaketime \
    && ln -s /usr/lib/*/faketime/libfaketimeMT.so.1 /opt/faketime.so \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o 1000 -g 1000 -m 700 /data
USER 1000:1000
RUN echo +0 > /tmp/offset
