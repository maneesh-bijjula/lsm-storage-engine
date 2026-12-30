FROM ubuntu:24.04 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential cmake ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY CMakeLists.txt ./
COPY include ./include
COPY src ./src
COPY bench ./bench
COPY tests ./tests

RUN cmake -S . -B /build -DCMAKE_BUILD_TYPE=Release && \
    cmake --build /build --parallel && \
    ctest --test-dir /build --output-on-failure

FROM ubuntu:24.04 AS runtime

RUN useradd --create-home --shell /bin/bash lsm && \
    mkdir -p /data && chown lsm:lsm /data

COPY --from=builder /build/lsm_cli /usr/local/bin/lsm_cli
COPY --from=builder /build/lsm_bench /usr/local/bin/lsm_bench

USER lsm
WORKDIR /data
VOLUME ["/data"]

ENTRYPOINT ["lsm_cli"]
CMD ["/data/db"]
