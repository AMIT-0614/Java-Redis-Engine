# Custom Redis Engine & Cross-Platform Console in Java

A full-fledged, multi-protocol **Redis-compatible database engine** built from scratch in pure Java (zero external dependencies), complete with a **non-blocking NIO event loop**, **binary-safe RESP parser**, **native Windows desktop executables**, and a **mobile-friendly Web & Owner Control Portal**.

## Live Demo & Downloads
- **Live Web Portal (PC & Mobile Browsers):** [JAVA-Redis-Engine](https://java-redis-engine.onrender.com) *(Runs directly in Chrome, Edge, Safari, or any web browser)*
- **Windows Desktop Application (`.exe`):** [Download v1.0.0 Release](https://github.com/AMIT-0614/Java-Redis-Engine/releases/latest) *(Standalone 64-bit executables with bundled JVM)*

---

## Key Features

### 1. Core Database Engine (`Rediss.java`)
- **Single-Threaded Non-Blocking Event Loop:** Built with `java.nio.channels.Selector` and `ServerSocketChannel` to handle concurrent clients efficiently.
- **Binary-Safe RESP Protocol:** Full support for RESP Arrays (`*`), Bulk Strings (`$`), Simple Strings (`+`), Integers (`:`), Errors (`-`), and inline commands.
- **5 Complete Data Structures:**
    - **Strings & Counters:** `SET`, `GET`, `INCR`, `DECR`, `DEL`, `EXISTS`
    - **Lists:** `LPUSH`, `RPUSH`, `LPOP`, `LRANGE`
    - **Hashes:** `HSET`, `HGET`, `HGETALL`
    - **Sets:** `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`
    - **Sorted Sets:** `ZADD`, `ZRANGE [WITHSCORES]`
- **Transactions & Messaging:** Atomic command queuing (`MULTI`, `EXEC`, `DISCARD`) and real-time `PUBLISH` / `SUBSCRIBE` channels.
- **Persistence & Expiration:** Append-Only File (`appendonly.aof`) durability with startup replay, log compaction (`BGREWRITEAOF`), and active/passive TTL expiration (`EX`, `PX`, `EXPIRE`, `TTL`).
- **Security & Diagnostics:** Password authentication (`--requirepass` + `AUTH`), `CLIENT LIST` / `CLIENT KILL`, `INFO`, `DBSIZE`, `TYPE`, and `KEYS`.

### 2. Cross-Platform Clients & Owner Control Panel
- **Terminal CLI (`client.java`):** Interactive `127.0.0.1:6379>` shell with quoted-argument support and live Pub/Sub listener mode.
- **Native Windows Desktop Apps (`jpackage`):** Standalone `JavaRedisServer.exe` and `JavaRedisCLI.exe` bundled with a private JVM runtime.
- **Web & Mobile Control Portal (`WebClient.java`):** Responsive dark-mode UI for PC and mobile browsers featuring user registration, unique username enforcement, and an **Owner Account Manager** to view user profiles and ban/revoke access in real time.

---

## Project Structure

```text
src/Redis/
├── Rediss.java         # Core NIO Redis server & RESP engine
├── client.java         # Interactive terminal CLI client
├── WebClient.java      # Web/Mobile UI + User Auth & Owner Control Panel
└── CloudLauncher.java  # Combined entrypoint for cloud deployment
