FROM debian:bookworm-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ ninja-build libssl-dev
WORKDIR /src
COPY CMakeLists.txt .
COPY include/ include/
COPY src/ src/
COPY apps/ apps/
COPY benchmarks/ benchmarks/
RUN cmake -S . -B out -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF && cmake --build out -j 2

FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends libstdc++6 libssl3 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir 'PyMySQL[rsa]==1.1.2' 'paho-mqtt==2.1.0'
COPY --from=build /src/out/mqtt-broker /src/out/ems-gateway /usr/local/bin/
WORKDIR /app
COPY ems/ ./
ENV PYTHONUNBUFFERED=1
