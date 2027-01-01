# mini-redis (Java 21)

A lightweight, RESP-compatible Redis server built from scratch in pure Java 21 with zero external dependencies.

## Features
- **Networking & Concurrency:** TCP server on port 6379 using Java 21 Virtual Threads
- **Protocol:** RESP (Redis Serialization Protocol) array & bulk string parser (compatible with redis-cli and redis-benchmark)
- **Commands:** PING, ECHO, SET (with EX/PX), GET, DEL, EXISTS, TTL, INCR, KEYS
- **Expiration:** Passive TTL eviction on access + background active TTL sweeper (1s interval)
- **Persistence:** Append-Only File (appendonly.aof) replayed on startup (SET, DEL, INCR)

## Run
	javac src/Main.java && java -cp src Main

## Benchmark (redis-benchmark -t set,get,ping -n 10000 -c 50 -q)
- PING_INLINE: 82,644.62 req/sec (p50 = 0.335 ms)
- PING_MBULK: 101,010.10 req/sec (p50 = 0.279 ms)
- SET: 69,930.07 req/sec (p50 = 0.663 ms)
- GET: 161,290.33 req/sec (p50 = 0.143 ms)
