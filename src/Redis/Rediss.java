package Redis;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

public class Rediss {

    static class RedisObject {
        Object data; // String, LinkedList<String>, Map<String, String>, Set<String>, or SortedSetData
        Long expiresAt;

        RedisObject(Object data, Long expiresAt) {
            this.data = data;
            this.expiresAt = expiresAt;
        }

        boolean isExpired() {
            return expiresAt != null && System.currentTimeMillis() > expiresAt;
        }

        String getTypeName() {
            if (data instanceof String) return "string";
            if (data instanceof LinkedList) return "list";
            if (data instanceof Map) return "hash";
            if (data instanceof Set) return "set";
            if (data instanceof SortedSetData) return "zset";
            return "none";
        }
    }

    static class SortedSetData {
        Map<String, Double> scores = new HashMap<>();
        TreeSet<Map.Entry<String, Double>> ordered = new TreeSet<>((a, b) -> {
            int cmp = Double.compare(a.getValue(), b.getValue());
            return cmp != 0 ? cmp : a.getKey().compareTo(b.getKey());
        });

        int add(String member, double score) {
            Double oldScore = scores.get(member);
            int added = 0;
            if (oldScore != null) {
                ordered.remove(new AbstractMap.SimpleEntry<>(member, oldScore));
            } else {
                added = 1;
            }
            scores.put(member, score);
            ordered.add(new AbstractMap.SimpleEntry<>(member, score));
            return added;
        }

        List<Map.Entry<String, Double>> range(int start, int stop) {
            List<Map.Entry<String, Double>> list = new ArrayList<>(ordered);
            int size = list.size();
            if (start < 0) start = size + start;
            if (stop < 0) stop = size + stop;
            start = Math.max(0, start);
            stop = Math.min(size - 1, stop);
            if (start > stop || start >= size) return Collections.emptyList();
            return list.subList(start, stop + 1);
        }
    }

    // Core Storage & Client State
    private static final Map<String, RedisObject> store = new HashMap<>();
    private static final Map<SocketChannel, ByteArrayOutputStream> clientBuffers = new HashMap<>();
    private static final Set<SocketChannel> authenticatedClients = new HashSet<>();

    // Transactions (MULTI / EXEC) State
    private static final Map<SocketChannel, List<List<String>>> transactionQueues = new HashMap<>();

    // Pub/Sub Messaging State
    private static final Map<String, Set<SocketChannel>> pubSubChannels = new HashMap<>();
    private static final Map<SocketChannel, Set<String>> clientSubscriptions = new HashMap<>();

    // Server Config & Stats
    private static String requiredPassword = null;
    private static final Path AOF_PATH = Paths.get("appendonly.aof");
    private static boolean isReplayingAof = false;
    private static long lastActiveExpireRun = System.currentTimeMillis();
    private static final long startTimeMillis = System.currentTimeMillis();
    private static long totalCommandsProcessed = 0;

    public static void main(String[] args) throws IOException {
        int port = 6379;
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--port") && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            } else if (args[i].equals("--requirepass") && i + 1 < args.length) {
                requiredPassword = args[++i];
            }
        }

        loadFromAof();

        Selector selector = Selector.open();
        ServerSocketChannel serverChannel = ServerSocketChannel.open();
        serverChannel.bind(new InetSocketAddress(port));
        serverChannel.configureBlocking(false);
        serverChannel.register(selector, SelectionKey.OP_ACCEPT);

        System.out.println("============================================================");
        System.out.println("  Full-Fledged Java Redis Server Ready");
        System.out.println("  Port: " + port + " | Auth: " + (requiredPassword != null));
        System.out.println("  Features: Strings, Lists, Hashes, Sets, ZSets, Pub/Sub, Tx");
        System.out.println("============================================================");

        ByteBuffer readBuffer = ByteBuffer.allocate(8192);

        while (true) {
            selector.select(100);
            runActiveExpiration();

            Iterator<SelectionKey> keys = selector.selectedKeys().iterator();
            while (keys.hasNext()) {
                SelectionKey key = keys.next();
                keys.remove();
                if (!key.isValid()) continue;

                try {
                    if (key.isAcceptable()) {
                        acceptClient(serverChannel, selector);
                    } else if (key.isReadable()) {
                        readFromClient(key, readBuffer);
                    }
                } catch (IOException e) {
                    closeClient(key);
                }
            }
        }
    }

    private static void acceptClient(ServerSocketChannel serverChannel, Selector selector) throws IOException {
        SocketChannel client = serverChannel.accept();
        if (client != null) {
            client.configureBlocking(false);
            client.register(selector, SelectionKey.OP_READ);
            clientBuffers.put(client, new ByteArrayOutputStream());
            if (requiredPassword == null) {
                authenticatedClients.add(client);
            }
            System.out.println("Client connected: " + client.getRemoteAddress());
        }
    }

    private static void readFromClient(SelectionKey key, ByteBuffer readBuffer) throws IOException {
        SocketChannel client = (SocketChannel) key.channel();
        readBuffer.clear();

        int bytesRead = client.read(readBuffer);
        if (bytesRead == -1) {
            closeClient(key);
            return;
        }
        if (bytesRead == 0) return;

        readBuffer.flip();
        byte[] incoming = new byte[readBuffer.remaining()];
        readBuffer.get(incoming);

        ByteArrayOutputStream buffer = clientBuffers.get(client);
        buffer.write(incoming);
        processClientBuffer(client, buffer);
    }

    private static void closeClient(SelectionKey key) {
        try {
            SocketChannel client = (SocketChannel) key.channel();
            System.out.println("Client disconnected: " + client.getRemoteAddress());
            clientBuffers.remove(client);
            authenticatedClients.remove(client);
            transactionQueues.remove(client);

            Set<String> subs = clientSubscriptions.remove(client);
            if (subs != null) {
                for (String ch : subs) {
                    Set<SocketChannel> subscribers = pubSubChannels.get(ch);
                    if (subscribers != null) {
                        subscribers.remove(client);
                        if (subscribers.isEmpty()) pubSubChannels.remove(ch);
                    }
                }
            }

            key.cancel();
            client.close();
        } catch (IOException ignored) {}
    }

    private static void processClientBuffer(SocketChannel client, ByteArrayOutputStream buffer) throws IOException {
        byte[] data = buffer.toByteArray();
        int offset = 0;
        ByteArrayOutputStream responseOut = new ByteArrayOutputStream();

        while (offset < data.length) {
            if (data[offset] != '*') {
                int lineEnd = findCRLF(data, offset);
                if (lineEnd == -1) break;
                String inline = new String(data, offset, lineEnd - offset, StandardCharsets.UTF_8).trim();
                offset = lineEnd + 2;
                if (!inline.isEmpty()) {
                    routeCommand(client, Arrays.asList(inline.split("\\s+")), responseOut);
                }
                continue;
            }

            int arrayHeaderEnd = findCRLF(data, offset);
            if (arrayHeaderEnd == -1) break;

            int argCount;
            try {
                argCount = Integer.parseInt(new String(data, offset + 1, arrayHeaderEnd - (offset + 1), StandardCharsets.UTF_8));
            } catch (NumberFormatException e) {
                writeError(responseOut, "ERR Protocol error: invalid multibulk length");
                offset = data.length;
                break;
            }

            int cursor = arrayHeaderEnd + 2;
            List<String> args = new ArrayList<>(argCount);
            boolean incomplete = false;

            for (int i = 0; i < argCount; i++) {
                if (cursor >= data.length || data[cursor] != '$') {
                    incomplete = true;
                    break;
                }
                int lenEnd = findCRLF(data, cursor);
                if (lenEnd == -1) {
                    incomplete = true;
                    break;
                }

                int byteLen;
                try {
                    byteLen = Integer.parseInt(new String(data, cursor + 1, lenEnd - (cursor + 1), StandardCharsets.UTF_8));
                } catch (NumberFormatException e) {
                    writeError(responseOut, "ERR Protocol error: invalid bulk length");
                    offset = data.length;
                    incomplete = false;
                    args.clear();
                    break;
                }

                int dataStart = lenEnd + 2;
                int dataEnd = dataStart + byteLen;
                if (dataEnd + 2 > data.length) {
                    incomplete = true;
                    break;
                }

                args.add(new String(data, dataStart, byteLen, StandardCharsets.UTF_8));
                cursor = dataEnd + 2;
            }
            if (incomplete) break;
            if (!args.isEmpty()) {
                offset = cursor;
                routeCommand(client, args, responseOut);
            }
        }
        buffer.reset();
        if (offset < data.length) {
            buffer.write(data, offset, data.length - offset);
        }
        byte[] replyBytes = responseOut.toByteArray();
        if (replyBytes.length > 0 && client != null) {
            writeToSocket(client, replyBytes);
        }
    }

    private static void writeToSocket(SocketChannel client, byte[] bytes) throws IOException {
        ByteBuffer outBuf = ByteBuffer.wrap(bytes);
        while (outBuf.hasRemaining()) {
            client.write(outBuf);
        }
    }
    private static int findCRLF(byte[] data, int start) {
        for (int i = start; i < data.length - 1; i++) {
            if (data[i] == '\r' && data[i + 1] == '\n') return i;
        }
        return -1;
    }
// --- Command Router (Handles AUTH, Pub/Sub mode, and MULTI/EXEC Transactions) ---

    private static void routeCommand(SocketChannel client, List<String> args, OutputStream out) throws IOException {
        if (args.isEmpty()) return;
        String cmd = args.get(0).toUpperCase();
        if (!isReplayingAof) totalCommandsProcessed++;
        if (cmd.equals("AUTH")) {
            handleAuth(client, args, out);
            return;
        }
        if (client != null && requiredPassword != null && !authenticatedClients.contains(client)) {
            writeError(out, "NOAUTH Authentication required.");
            return;
        }

        // Pub/Sub mode restriction (Subscribed clients can only run SUBSCRIBE, UNSUBSCRIBE, PING, QUIT)
        if (client != null && clientSubscriptions.containsKey(client) && !clientSubscriptions.get(client).isEmpty()) {
            if (!cmd.equals("SUBSCRIBE") && !cmd.equals("UNSUBSCRIBE") && !cmd.equals("PING")) {
                writeError(out, "ERR Can't execute '" + cmd.toLowerCase() + "': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT are allowed in this context");
                return;
            }
        }

        // Transaction handling (MULTI / EXEC / DISCARD)
        if (client != null) {
            if (cmd.equals("MULTI")) {
                if (transactionQueues.containsKey(client)) {
                    writeError(out, "ERR MULTI calls can not be nested");
                } else {
                    transactionQueues.put(client, new ArrayList<>());
                    writeSimpleString(out, "OK");
                }
                return;
            }
            if (cmd.equals("DISCARD")) {
                if (transactionQueues.remove(client) == null) {
                    writeError(out, "ERR DISCARD without MULTI");
                } else {
                    writeSimpleString(out, "OK");
                }
                return;
            }
            if (cmd.equals("EXEC")) {
                List<List<String>> queue = transactionQueues.remove(client);
                if (queue == null) {
                    writeError(out, "ERR EXEC without MULTI");
                } else {
                    writeArrayHeader(out, queue.size());
                    for (List<String> queuedCmd : queue) {
                        executeCommand(client, queuedCmd, out);
                    }
                }
                return;
            }
            if (transactionQueues.containsKey(client)) {
                transactionQueues.get(client).add(args);
                writeSimpleString(out, "QUEUED");
                return;
            }
        }

        executeCommand(client, args, out);
    }

    private static void executeCommand(SocketChannel client, List<String> args, OutputStream out) throws IOException {
        String cmd = args.get(0).toUpperCase();
        switch (cmd) {
            case "PING":
                if (args.size() == 1) writeSimpleString(out, "PONG");
                else writeBulkString(out, args.get(1));
                break;
            case "ECHO":
                if (args.size() != 2) writeError(out, "ERR wrong number of arguments for 'echo'");
                else writeBulkString(out, args.get(1));
                break;
            case "COMMAND":
                writeArrayHeader(out, 0);
                break;
            case "INFO":
                handleInfo(out);
                break;
            case "DBSIZE":
                runActiveExpiration();
                writeInteger(out, store.size());
                break;
            case "FLUSHALL":
            case "FLUSHDB":
                store.clear();
                appendToAof(Collections.singletonList("FLUSHALL"));
                writeSimpleString(out, "OK");
                break;
            case "TYPE":
                if (args.size() != 2) writeError(out, "ERR wrong number of arguments for 'type'");
                else {
                    RedisObject obj = getValidObject(args.get(1));
                    writeSimpleString(out, obj == null ? "none" : obj.getTypeName());
                }
                break;
            case "SET":
                handleSet(args, out);
                break;
            case "GET":
                handleGet(args, out);
                break;
            case "INCR":
                handleIncrBy(args, out, 1);
                break;
            case "DECR":
                handleIncrBy(args, out, -1);
                break;
            case "DEL":
                int deleted = 0;
                for (int i = 1; i < args.size(); i++) {
                    if (store.remove(args.get(i)) != null) deleted++;
                }
                if (deleted > 0) appendToAof(args);
                writeInteger(out, deleted);
                break;
            case "EXISTS":
                int exists = 0;
                for (int i = 1; i < args.size(); i++) {
                    if (getValidObject(args.get(i)) != null) exists++;
                }
                writeInteger(out, exists);
                break;
            case "EXPIRE":
                handleExpire(args, out);
                break;
            case "TTL":
                handleTtl(args, out);
                break;
            case "KEYS":
                List<String> matched = new ArrayList<>();
                for (String k : new ArrayList<>(store.keySet())) {
                    if (getValidObject(k) != null) matched.add(k);
                }
                writeArrayHeader(out, matched.size());
                for (String k : matched) writeBulkString(out, k);
                break;
            case "LPUSH":
                handlePush(args, out, true);
                break;
            case "RPUSH":
                handlePush(args, out, false);
                break;
            case "LPOP":
                handlePop(args, out);
                break;
            case "LRANGE":
                handleLRange(args, out);
                break;
            case "HSET":
                handleHSet(args, out);
                break;
            case "HGET":
                handleHGet(args, out);
                break;
            case "HGETALL":
                handleHGetAll(args, out);
                break;
            case "SADD":
                handleSAdd(args, out);
                break;
            case "SREM":
                handleSRem(args, out);
                break;
            case "SMEMBERS":
                handleSMembers(args, out);
                break;
            case "SISMEMBER":
                handleSIsMember(args, out);
                break;
            case "SCARD":
                handleSCard(args, out);
                break;
            case "ZADD":
                handleZAdd(args, out);
                break;
            case "ZRANGE":
                handleZRange(args, out);
                break;
            case "SUBSCRIBE":
                handleSubscribe(client, args, out);
                break;
            case "UNSUBSCRIBE":
                handleUnsubscribe(client, args, out);
                break;
            case "PUBLISH":
                handlePublish(args, out);
                break;
            case "BGREWRITEAOF":
                rewriteAof();
                writeSimpleString(out, "Background append only file rewriting started");
                break;
            default:
                writeError(out, "ERR unknown command '" + cmd + "'");
        }
    }

    private static void handleInfo(OutputStream out) throws IOException {
        long uptimeSec = (System.currentTimeMillis() - startTimeMillis) / 1000L;
        long usedMem = Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
        String info = "# Server\r\n" +
                "redis_version:7.2.0-java-custom\r\n" +
                "os:" + System.getProperty("os.name") + "\r\n" +
                "uptime_in_seconds:" + uptimeSec + "\r\n" +
                "# Clients\r\n" +
                "connected_clients:" + clientBuffers.size() + "\r\n" +
                "# Memory\r\n" +
                "used_memory:" + usedMem + "\r\n" +
                "used_memory_human:" + (usedMem / 1024) + "K\r\n" +
                "# Stats\r\n" +
                "total_commands_processed:" + totalCommandsProcessed + "\r\n" +
                "# Keyspace\r\n" +
                "db0:keys=" + store.size() + "\r\n";
        writeBulkString(out, info);
    }

    private static void handleAuth(SocketChannel client, List<String> args, OutputStream out) throws IOException {
        if (args.size() != 2) {
            writeError(out, "ERR wrong number of arguments for 'auth'");
            return;
        }
        if (requiredPassword == null) {
            writeError(out, "ERR Client sent AUTH, but no password is set");
            return;
        }
        if (requiredPassword.equals(args.get(1))) {
            if (client != null) authenticatedClients.add(client);
            writeSimpleString(out, "OK");
        } else {
            writeError(out, "WRONGPASS invalid username-password pair or user is disabled.");
        }
    }

    private static RedisObject getValidObject(String key) {
        RedisObject obj = store.get(key);
        if (obj == null) return null;
        if (obj.isExpired()) {
            store.remove(key);
            return null;
        }
        return obj;
    }
    private static void handleSet(List<String> args, OutputStream out) throws IOException {
        if (args.size() < 3) {
            writeError(out, "ERR wrong number of arguments for 'set'");
            return;
        }
        String key = args.get(1);
        String val = args.get(2);
        Long expiresAt = null;
        for (int i = 3; i < args.size(); i++) {
            String opt = args.get(i).toUpperCase();
            if ((opt.equals("EX") || opt.equals("PX")) && i + 1 < args.size()) {
                long ttl = Long.parseLong(args.get(++i));
                expiresAt = System.currentTimeMillis() + (opt.equals("EX") ? ttl * 1000L : ttl);
            }
        }
        store.put(key, new RedisObject(val, expiresAt));
        appendToAof(args);
        writeSimpleString(out, "OK");
    }

    private static void handleGet(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 2) {
            writeError(out, "ERR wrong number of arguments for 'get'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) writeNullBulkString(out);
        else if (!(obj.data instanceof String)) writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
        else writeBulkString(out, (String) obj.data);
    }
    private static void handleIncrBy(List<String> args, OutputStream out, long delta) throws IOException {
        if (args.size() != 2) {
            writeError(out, "ERR wrong number of arguments");
            return;
        }
        String key = args.get(1);
        RedisObject obj = getValidObject(key);
        long current = 0;
        Long expiresAt = null;
        if (obj != null) {
            if (!(obj.data instanceof String)) {
                writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
                return;
            }
            try {
                current = Long.parseLong((String) obj.data);
                expiresAt = obj.expiresAt;
            } catch (NumberFormatException e) {
                writeError(out, "ERR value is not an integer or out of range");
                return;
            }
        }
        long updated = current + delta;
        store.put(key, new RedisObject(String.valueOf(updated), expiresAt));
        appendToAof(Arrays.asList("SET", key, String.valueOf(updated)));
        writeInteger(out, updated);
    }
    private static void handleExpire(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 3) {
            writeError(out, "ERR wrong number of arguments for 'expire'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) {
            writeInteger(out, 0);
            return;
        }
        obj.expiresAt = System.currentTimeMillis() + (Long.parseLong(args.get(2)) * 1000L);
        writeInteger(out, 1);
    }

    private static void handleTtl(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 2) {
            writeError(out, "ERR wrong number of arguments for 'ttl'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) writeInteger(out, -2);
        else if (obj.expiresAt == null) writeInteger(out, -1);
        else writeInteger(out, Math.max(0, (obj.expiresAt - System.currentTimeMillis()) / 1000L));
    }
    @SuppressWarnings("unchecked")
    private static void handlePush(List<String> args, OutputStream out, boolean left) throws IOException {
        if (args.size() < 3) {
            writeError(out, "ERR wrong number of arguments");
            return;
        }
        String key = args.get(1);
        RedisObject obj = getValidObject(key);
        LinkedList<String> list;
        if (obj == null) {
            list = new LinkedList<>();
            store.put(key, new RedisObject(list, null));
        } else if (obj.data instanceof LinkedList) {
            list = (LinkedList<String>) obj.data;
        } else {
            writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
            return;
        }
        for (int i = 2; i < args.size(); i++) {
            if (left) list.addFirst(args.get(i));
            else list.addLast(args.get(i));
        }
        appendToAof(args);
        writeInteger(out, list.size());
    }

    @SuppressWarnings("unchecked")
    private static void handlePop(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 2) {
            writeError(out, "ERR wrong number of arguments for 'lpop'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) {
            writeNullBulkString(out);
            return;
        }
        if (!(obj.data instanceof LinkedList)) {
            writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
            return;
        }
        LinkedList<String> list = (LinkedList<String>) obj.data;
        if (list.isEmpty()) writeNullBulkString(out);
        else {
            String val = list.removeFirst();
            if (list.isEmpty()) store.remove(args.get(1));
            appendToAof(args);
            writeBulkString(out, val);
        }
    }

    @SuppressWarnings("unchecked")
    private static void handleLRange(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 4) {
            writeError(out, "ERR wrong number of arguments for 'lrange'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) {
            writeArrayHeader(out, 0);
            return;
        }
        if (!(obj.data instanceof LinkedList)) {
            writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
            return;
        }
        LinkedList<String> list = (LinkedList<String>) obj.data;
        int size = list.size();
        int start = Integer.parseInt(args.get(2));
        int stop = Integer.parseInt(args.get(3));
        if (start < 0) start = size + start;
        if (stop < 0) stop = size + stop;
        start = Math.max(0, start);
        stop = Math.min(size - 1, stop);
        if (start > stop || start >= size) {
            writeArrayHeader(out, 0);
            return;
        }
        writeArrayHeader(out, stop - start + 1);
        for (int i = start; i <= stop; i++) writeBulkString(out, list.get(i));
    }

    @SuppressWarnings("unchecked")
    private static void handleHSet(List<String> args, OutputStream out) throws IOException {
        if (args.size() < 4 || args.size() % 2 != 0) {
            writeError(out, "ERR wrong number of arguments for 'hset'");
            return;
        }
        String key = args.get(1);
        RedisObject obj = getValidObject(key);
        Map<String, String> hash;
        if (obj == null) {
            hash = new LinkedHashMap<>();
            store.put(key, new RedisObject(hash, null));
        } else if (obj.data instanceof Map) {
            hash = (Map<String, String>) obj.data;
        } else {
            writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
            return;
        }
        int added = 0;
        for (int i = 2; i < args.size(); i += 2) {
            if (hash.put(args.get(i), args.get(i + 1)) == null) added++;
        }
        appendToAof(args);
        writeInteger(out, added);
    }
    @SuppressWarnings("unchecked")
    private static void handleHGet(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 3) {
            writeError(out, "ERR wrong number of arguments for 'hget'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) writeNullBulkString(out);
        else if (!(obj.data instanceof Map)) writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
        else {
            String val = ((Map<String, String>) obj.data).get(args.get(2));
            if (val == null) writeNullBulkString(out);
            else writeBulkString(out, val);
        }
    }

    @SuppressWarnings("unchecked")
    private static void handleHGetAll(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 2) {
            writeError(out, "ERR wrong number of arguments for 'hgetall'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) writeArrayHeader(out, 0);
        else if (!(obj.data instanceof Map)) writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
        else {
            Map<String, String> hash = (Map<String, String>) obj.data;
            writeArrayHeader(out, hash.size() * 2);
            for (Map.Entry<String, String> entry : hash.entrySet()) {
                writeBulkString(out, entry.getKey());
                writeBulkString(out, entry.getValue());
            }
        }
    }

    // --- Sets: SADD, SREM, SMEMBERS, SISMEMBER, SCARD ---
    @SuppressWarnings("unchecked")
    private static void handleSAdd(List<String> args, OutputStream out) throws IOException {
        if (args.size() < 3) {
            writeError(out, "ERR wrong number of arguments for 'sadd'");
            return;
        }
        String key = args.get(1);
        RedisObject obj = getValidObject(key);
        Set<String> set;
        if (obj == null) {
            set = new LinkedHashSet<>();
            store.put(key, new RedisObject(set, null));
        } else if (obj.data instanceof Set) {
            set = (Set) obj.data;
        } else {
            writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
            return;
        }
        int added = 0;
        for (int i = 2; i < args.size(); i++) {
            if (set.add(args.get(i))) added++;
        }
        if (added > 0) appendToAof(args);
        writeInteger(out, added);
    }
    @SuppressWarnings("unchecked")
    private static void handleSRem(List<String> args, OutputStream out) throws IOException {
        if (args.size() < 3) {
            writeError(out, "ERR wrong number of arguments for 'srem'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) {
            writeInteger(out, 0);
            return;
        }
        if (!(obj.data instanceof Set)) {
            writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
            return;
        }
        Set<String> set = (Set<String>) obj.data;
        int removed = 0;
        for (int i = 2; i < args.size(); i++) {
            if (set.remove(args.get(i))) removed++;
        }
        if (set.isEmpty()) store.remove(args.get(1));
        if (removed > 0) appendToAof(args);
        writeInteger(out, removed);
    }
    @SuppressWarnings("unchecked")
    private static void handleSMembers(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 2) {
            writeError(out, "ERR wrong number of arguments for 'smembers'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) writeArrayHeader(out, 0);
        else if (!(obj.data instanceof Set)) writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
        else {
            Set<String> set = (Set<String>) obj.data;
            writeArrayHeader(out, set.size());
            for (String m : set) writeBulkString(out, m);
        }
    }
    @SuppressWarnings("unchecked")
    private static void handleSIsMember(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 3) {
            writeError(out, "ERR wrong number of arguments for 'sismember'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) writeInteger(out, 0);
        else if (!(obj.data instanceof Set)) writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
        else writeInteger(out, ((Set) obj.data).contains(args.get(2)) ? 1 : 0);
    }
    @SuppressWarnings("unchecked")
    private static void handleSCard(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 2) {
            writeError(out, "ERR wrong number of arguments for 'scard'");
            return;
        }
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) writeInteger(out, 0);
        else if (!(obj.data instanceof Set)) writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
        else writeInteger(out, ((Set) obj.data).size());
    }

    // --- Sorted Sets: ZADD, ZRANGE ---
    private static void handleZAdd(List<String> args, OutputStream out) throws IOException {
        if (args.size() < 4 || args.size() % 2 != 0) {
            writeError(out, "ERR wrong number of arguments for 'zadd'");
            return;
        }
        String key = args.get(1);
        RedisObject obj = getValidObject(key);
        SortedSetData zset;
        if (obj == null) {
            zset = new SortedSetData();
            store.put(key, new RedisObject(zset, null));
        } else if (obj.data instanceof SortedSetData) {
            zset = (SortedSetData) obj.data;
        } else {
            writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
            return;
        }
        int added = 0;
        try {
            for (int i = 2; i < args.size(); i += 2) {
                double score = Double.parseDouble(args.get(i));
                String member = args.get(i + 1);
                added += zset.add(member, score);
            }
        } catch (NumberFormatException e) {
            writeError(out, "ERR value is not a valid float");
            return;
        }
        appendToAof(args);
        writeInteger(out, added);
    }

    private static void handleZRange(List<String> args, OutputStream out) throws IOException {
        if (args.size() < 4 || args.size() > 5) {
            writeError(out, "ERR wrong number of arguments for 'zrange'");
            return;
        }
        boolean withScores = args.size() == 5 && args.get(4).equalsIgnoreCase("WITHSCORES");
        RedisObject obj = getValidObject(args.get(1));
        if (obj == null) {
            writeArrayHeader(out, 0);
            return;
        }
        if (!(obj.data instanceof SortedSetData)) {
            writeError(out, "WRONGTYPE Operation against a key holding the wrong kind of value");
            return;
        }
        SortedSetData zset = (SortedSetData) obj.data;
        List<Map.Entry<String, Double>> slice = zset.range(Integer.parseInt(args.get(2)), Integer.parseInt(args.get(3)));
        writeArrayHeader(out, withScores ? slice.size() * 2 : slice.size());
        for (Map.Entry<String, Double> entry : slice) {
            writeBulkString(out, entry.getKey());
            if (withScores) {
                double s = entry.getValue();
                writeBulkString(out, s == (long) s ? String.valueOf((long) s) : String.valueOf(s));
            }
        }
    }

    // --- Pub/Sub Messaging: SUBSCRIBE, UNSUBSCRIBE, PUBLISH ---
    private static void handleSubscribe(SocketChannel client, List<String> args, OutputStream out) throws IOException {
        if (args.size() < 2 || client == null) {
            writeError(out, "ERR wrong number of arguments for 'subscribe'");
            return;
        }
        Set<String> subs = clientSubscriptions.computeIfAbsent(client, k -> new HashSet<>());
        for (int i = 1; i < args.size(); i++) {
            String channel = args.get(i);
            subs.add(channel);
            pubSubChannels.computeIfAbsent(channel, k -> new HashSet<>()).add(client);
            writeArrayHeader(out, 3);
            writeBulkString(out, "subscribe");
            writeBulkString(out, channel);
            writeInteger(out, subs.size());
        }
    }

    private static void handleUnsubscribe(SocketChannel client, List<String> args, OutputStream out) throws IOException {
        if (client == null) return;
        Set<String> subs = clientSubscriptions.getOrDefault(client, new HashSet<>());
        List<String> targets = args.size() > 1 ? args.subList(1, args.size()) : new ArrayList<>(subs);
        if (targets.isEmpty()) {
            writeArrayHeader(out, 3);
            writeBulkString(out, "unsubscribe");
            writeNullBulkString(out);
            writeInteger(out, 0);
            return;
        }
        for (String channel : targets) {
            subs.remove(channel);
            Set<SocketChannel> channelSubs = pubSubChannels.get(channel);
            if (channelSubs != null) {
                channelSubs.remove(client);
                if (channelSubs.isEmpty()) pubSubChannels.remove(channel);
            }
            writeArrayHeader(out, 3);
            writeBulkString(out, "unsubscribe");
            writeBulkString(out, channel);
            writeInteger(out, subs.size());
        }
        if (subs.isEmpty()) clientSubscriptions.remove(client);
    }

    private static void handlePublish(List<String> args, OutputStream out) throws IOException {
        if (args.size() != 3) {
            writeError(out, "ERR wrong number of arguments for 'publish'");
            return;
        }
        String channel = args.get(1);
        String message = args.get(2);
        Set<SocketChannel> subscribers = pubSubChannels.get(channel);
        if (subscribers == null || subscribers.isEmpty()) {
            writeInteger(out, 0);
            return;
        }

        ByteArrayOutputStream pushFrame = new ByteArrayOutputStream();
        writeArrayHeader(pushFrame, 3);
        writeBulkString(pushFrame, "message");
        writeBulkString(pushFrame, channel);
        writeBulkString(pushFrame, message);
        byte[] frameBytes = pushFrame.toByteArray();
        int delivered = 0;
        for (SocketChannel sub : new ArrayList<>(subscribers)) {
            if (sub.isOpen()) {
                try {
                    writeToSocket(sub, frameBytes);
                    delivered++;
                } catch (IOException ignored) {}
            }
        }
        writeInteger(out, delivered);
    }

    private static void runActiveExpiration() {
        long now = System.currentTimeMillis();
        if (now - lastActiveExpireRun < 100) return;
        lastActiveExpireRun = now;
        store.entrySet().removeIf(entry -> entry.getValue().isExpired());
    }
    private static void writeSimpleString(OutputStream out, String s) throws IOException {
        if (out != null) out.write(("+" + s + "\r\n").getBytes(StandardCharsets.UTF_8));
    }
    private static void writeBulkString(OutputStream out, String s) throws IOException {
        if (out == null) return;
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        out.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8));
        out.write(bytes);
        out.write("\r\n".getBytes(StandardCharsets.UTF_8));
    }

    private static void writeNullBulkString(OutputStream out) throws IOException {
        if (out != null) out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
    }
    private static void writeInteger(OutputStream out, long n) throws IOException {
        if (out != null) out.write((":" + n + "\r\n").getBytes(StandardCharsets.UTF_8));
    }
    private static void writeArrayHeader(OutputStream out, int len) throws IOException {
        if (out != null) out.write(("*" + len + "\r\n").getBytes(StandardCharsets.UTF_8));
    }
    private static void writeError(OutputStream out, String err) throws IOException {
        if (out != null) out.write(("-" + err + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    // --- AOF Persistence & Compaction ---
    private static void appendToAof(List<String> args) {
        if (isReplayingAof) return;
        try {
            ByteArrayOutputStream resp = new ByteArrayOutputStream();
            writeArrayHeader(resp, args.size());
            for (String arg : args) writeBulkString(resp, arg);
            Files.write(AOF_PATH, resp.toByteArray(), StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("AOF Write Error: " + e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private static void rewriteAof() {
        try {
            Path tempAof = Paths.get("temp-rewrite.aof");
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            for (Map.Entry<String, RedisObject> entry : store.entrySet()) {
                String key = entry.getKey();
                RedisObject obj = entry.getValue();
                if (obj.isExpired()) continue;
                if (obj.data instanceof String) {
                    List<String> cmd = new ArrayList<>(Arrays.asList("SET", key, (String) obj.data));
                    if (obj.expiresAt != null) {
                        long remMs = obj.expiresAt - System.currentTimeMillis();
                        if (remMs <= 0) continue;
                        cmd.add("PX");
                        cmd.add(String.valueOf(remMs));
                    }
                    writeCommandToStream(out, cmd);
                } else if (obj.data instanceof LinkedList) {
                    LinkedList<String> list = (LinkedList<String>) obj.data;
                    if (!list.isEmpty()) {
                        List<String> cmd = new ArrayList<>(Arrays.asList("RPUSH", key));
                        cmd.addAll(list);
                        writeCommandToStream(out, cmd);
                    }
                } else if (obj.data instanceof Map) {
                    Map<String, String> map = (Map<String, String>) obj.data;
                    if (!map.isEmpty()) {
                        List<String> cmd = new ArrayList<>(Arrays.asList("HSET", key));
                        for (Map.Entry<String, String> f : map.entrySet()) {
                            cmd.add(f.getKey());
                            cmd.add(f.getValue());
                        }
                        writeCommandToStream(out, cmd);
                    }
                } else if (obj.data instanceof Set) {
                    Set<String> set = (Set<String>) obj.data;
                    if (!set.isEmpty()) {
                        List<String> cmd = new ArrayList<>(Arrays.asList("SADD", key));
                        cmd.addAll(set);
                        writeCommandToStream(out, cmd);
                    }
                } else if (obj.data instanceof SortedSetData) {
                    SortedSetData zset = (SortedSetData) obj.data;
                    if (!zset.ordered.isEmpty()) {
                        List<String> cmd = new ArrayList<>(Arrays.asList("ZADD", key));
                        for (Map.Entry<String, Double> m : zset.ordered) {
                            cmd.add(String.valueOf(m.getValue()));
                            cmd.add(m.getKey());
                        }
                        writeCommandToStream(out, cmd);
                    }
                }
            }

            Files.write(tempAof, out.toByteArray(), StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.move(tempAof, AOF_PATH, StandardCopyOption.REPLACE_EXISTING);
            System.out.println("AOF compaction complete (" + store.size() + " active keys).");
        } catch (IOException e) {
            System.err.println("AOF Rewrite Error: " + e.getMessage());
        }
    }
    private static void writeCommandToStream(OutputStream out, List<String> cmd) throws IOException {
        writeArrayHeader(out, cmd.size());
        for (String arg : cmd) writeBulkString(out, arg);
    }

    private static void loadFromAof() {
        if (!Files.exists(AOF_PATH)) return;
        System.out.println("Loading database from appendonly.aof...");
        isReplayingAof = true;
        try {
            byte[] fileBytes = Files.readAllBytes(AOF_PATH);
            ByteArrayOutputStream replayBuf = new ByteArrayOutputStream();
            replayBuf.write(fileBytes);
            processClientBuffer(null, replayBuf);
            System.out.println("Restored " + store.size() + " keys from disk.");
        } catch (IOException e) {
            System.err.println("AOF Load Error: " + e.getMessage());
        } finally {
            isReplayingAof = false;
        }
    }
}