FROM ubuntu:22.04

RUN apt-get update && apt-get install -y \
    g++ \
    make \
    librabbitmq-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY main.cpp .
RUN g++ -std=c++17 -O2 -o app main.cpp -lrabbitmq

CMD ["./app"]
