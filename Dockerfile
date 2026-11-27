FROM debian:bookworm-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc libc6-dev make liburing-dev libssl-dev uthash-dev \
    && rm -rf /var/lib/apt/lists/*
COPY daemon /src/daemon
RUN make -C /src/daemon clipd check debug

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 liburing2 libssl3 libasan8 libubsan1 procps \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/daemon/clipd /src/daemon/clipd-debug /usr/local/bin/
COPY cli/clipcli.py tools/ /opt/clip/
COPY cli/clipboard /usr/local/bin/clipboard
RUN chmod +x /usr/local/bin/clipboard && mkdir -p /run/clip /data /shared /files
ENV PYTHONDONTWRITEBYTECODE=1
WORKDIR /files
