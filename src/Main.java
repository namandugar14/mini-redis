import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.regex.Pattern;

public class Main {
    private static final int PORT = 6379;
    private static final String AOF_FILE = "appendonly.aof";
    private static final Object aofLock = new Object();
    private static BufferedWriter aofWriter;

    private record Entry(String value, long expiresAtMs) {
        boolean isExpired() {
            return expiresAtMs != -1 && System.currentTimeMillis() >= expiresAtMs;
        }
    }

    private static final ConcurrentHashMap<String, Entry> store = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Set<OutputStream>> channels = new ConcurrentHashMap<>();

    public static void main(String[] args) throws IOException {
        loadAof();

        aofWriter = Files.newBufferedWriter(
            Path.of(AOF_FILE),
            StandardCharsets.UTF_8,
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND
        );

        ScheduledExecutorService sweeper = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().factory());
        sweeper.scheduleAtFixedRate(Main::sweepExpiredKeys, 1, 1, TimeUnit.SECONDS);

        try (ServerSocket serverSocket = new ServerSocket(PORT)) {
            serverSocket.setReuseAddress(true);
            System.out.println("mini-redis listening on port " + PORT + " (AOF + TTL sweeper + Pub/Sub enabled)...");

            while (true) {
                Socket client = serverSocket.accept();
                Thread.ofVirtual().start(() -> handleClient(client));
            }
        }
    }

    private static void sweepExpiredKeys() {
        long now = System.currentTimeMillis();
        store.forEach((key, entry) -> {
            if (entry.expiresAtMs() != -1 && now >= entry.expiresAtMs()) {
                store.remove(key, entry);
            }
        });
    }

    private static void handleClient(Socket client) {
        Set<String> clientChannels = ConcurrentHashMap.newKeySet();
        OutputStream out = null;

        try (BufferedInputStream in = new BufferedInputStream(client.getInputStream())) {
            out = client.getOutputStream();

            while (true) {
                List<String> command = readRespArray(in);
                if (command == null || command.isEmpty()) {
                    break;
                }

                String cmd = command.get(0).toUpperCase();
                switch (cmd) {
                    case "PING" -> {
                        if (command.size() > 1) {
                            writeBulkString(out, command.get(1));
                        } else {
                            synchronized (out) {
                                out.write("+PONG\r\n".getBytes(StandardCharsets.UTF_8));
                            }
                        }
                    }
                    case "ECHO" -> {
                        if (command.size() > 1) {
                            writeBulkString(out, command.get(1));
                        } else {
                            writeError(out, "wrong number of arguments for 'echo' command");
                        }
                    }
                    case "SET" -> handleSet(command, out, true);
                    case "GET" -> {
                        if (command.size() < 2) {
                            writeError(out, "wrong number of arguments for 'get' command");
                        } else {
                            Entry entry = getActiveEntry(command.get(1));
                            if (entry == null) {
                                synchronized (out) {
                                    out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                                }
                            } else {
                                writeBulkString(out, entry.value());
                            }
                        }
                    }
                    case "INCR" -> handleIncr(command, out, true);
                    case "KEYS" -> handleKeys(command, out);
                    case "TTL" -> {
                        if (command.size() < 2) {
                            writeError(out, "wrong number of arguments for 'ttl' command");
                        } else {
                            Entry entry = getActiveEntry(command.get(1));
                            if (entry == null) {
                                writeInteger(out, -2);
                            } else if (entry.expiresAtMs() == -1) {
                                writeInteger(out, -1);
                            } else {
                                long remainingSec = Math.max(0, (entry.expiresAtMs() - System.currentTimeMillis() + 500) / 1000);
                                writeInteger(out, remainingSec);
                            }
                        }
                    }
                    case "DEL" -> handleDel(command, out, true);
                    case "EXISTS" -> {
                        if (command.size() < 2) {
                            writeError(out, "wrong number of arguments for 'exists' command");
                        } else {
                            long count = 0;
                            for (int i = 1; i < command.size(); i++) {
                                if (getActiveEntry(command.get(i)) != null) {
                                    count++;
                                }
                            }
                            writeInteger(out, count);
                        }
                    }
                    case "SUBSCRIBE" -> {
                        if (command.size() < 2) {
                            writeError(out, "wrong number of arguments for 'subscribe' command");
                        } else {
                            for (int i = 1; i < command.size(); i++) {
                                String channel = command.get(i);
                                channels.computeIfAbsent(channel, k -> ConcurrentHashMap.newKeySet()).add(out);
                                clientChannels.add(channel);
                                writeSubscribeAck(out, channel, clientChannels.size());
                            }
                        }
                    }
                    case "PUBLISH" -> {
                        if (command.size() < 3) {
                            writeError(out, "wrong number of arguments for 'publish' command");
                        } else {
                            long delivered = publishMessage(command.get(1), command.get(2));
                            writeInteger(out, delivered);
                        }
                    }
                    default -> writeError(out, "unknown command '" + cmd + "'");
                }
                synchronized (out) {
                    out.flush();
                }
            }
        } catch (IOException e) {
            // Client disconnected
        } finally {
            if (out != null) {
                for (String channel : clientChannels) {
                    Set<OutputStream> subs = channels.get(channel);
                    if (subs != null) {
                        subs.remove(out);
                        if (subs.isEmpty()) {
                            channels.remove(channel, subs);
                        }
                    }
                }
            }
            try {
                client.close();
            } catch (IOException ignored) {}
        }
    }

    private static long publishMessage(String channel, String message) {
        Set<OutputStream> subs = channels.get(channel);
        if (subs == null || subs.isEmpty()) return 0;

        byte[] chBytes = channel.getBytes(StandardCharsets.UTF_8);
        byte[] msgBytes = message.getBytes(StandardCharsets.UTF_8);
        String header = "*3\r\n$7\r\nmessage\r\n$" + chBytes.length + "\r\n";
        byte[] headerBytes = header.getBytes(StandardCharsets.UTF_8);
        byte[] midBytes = ("\r\n$" + msgBytes.length + "\r\n").getBytes(StandardCharsets.UTF_8);
        byte[] endBytes = "\r\n".getBytes(StandardCharsets.UTF_8);

        long count = 0;
        for (OutputStream sub : subs) {
            try {
                synchronized (sub) {
                    sub.write(headerBytes);
                    sub.write(chBytes);
                    sub.write(midBytes);
                    sub.write(msgBytes);
                    sub.write(endBytes);
                    sub.flush();
                }
                count++;
            } catch (IOException e) {
                subs.remove(sub);
            }
        }
        return count;
    }

    private static void writeSubscribeAck(OutputStream out, String channel, int subCount) throws IOException {
        byte[] chBytes = channel.getBytes(StandardCharsets.UTF_8);
        String resp = "*3\r\n$9\r\nsubscribe\r\n$" + chBytes.length + "\r\n";
        synchronized (out) {
            out.write(resp.getBytes(StandardCharsets.UTF_8));
            out.write(chBytes);
            out.write(("\r\n:" + subCount + "\r\n").getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void handleSet(List<String> command, OutputStream out, boolean persist) throws IOException {
        if (command.size() < 3) {
            if (out != null) writeError(out, "wrong number of arguments for 'set' command");
            return;
        }
        String key = command.get(1);
        String value = command.get(2);
        long expiresAtMs = -1;

        for (int i = 3; i < command.size(); i++) {
            String opt = command.get(i).toUpperCase();
            if ((opt.equals("EX") || opt.equals("PX")) && i + 1 < command.size()) {
                try {
                    long amount = Long.parseLong(command.get(++i));
                    long durationMs = opt.equals("EX") ? amount * 1000L : amount;
                    expiresAtMs = System.currentTimeMillis() + durationMs;
                } catch (NumberFormatException e) {
                    if (out != null) writeError(out, "value is not an integer or out of range");
                    return;
                }
            } else {
                if (out != null) writeError(out, "syntax error");
                return;
            }
        }

        store.put(key, new Entry(value, expiresAtMs));
        if (persist) {
            appendAof(command);
        }
        if (out != null) {
            synchronized (out) {
                out.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
            }
        }
    }

    private static void handleIncr(List<String> command, OutputStream out, boolean persist) throws IOException {
        if (command.size() < 2) {
            if (out != null) writeError(out, "wrong number of arguments for 'incr' command");
            return;
        }
        String key = command.get(1);
        try {
            long[] result = new long[1];
            store.compute(key, (k, existing) -> {
                if (existing == null || existing.isExpired()) {
                    result[0] = 1;
                    return new Entry("1", -1);
                }
                long current = Long.parseLong(existing.value());
                long next = current + 1;
                result[0] = next;
                return new Entry(String.valueOf(next), existing.expiresAtMs());
            });
            if (persist) {
                appendAof(command);
            }
            if (out != null) {
                writeInteger(out, result[0]);
            }
        } catch (NumberFormatException e) {
            if (out != null) writeError(out, "value is not an integer or out of range");
        }
    }

    private static void handleKeys(List<String> command, OutputStream out) throws IOException {
        String glob = command.size() > 1 ? command.get(1) : "*";
        Pattern pattern = Pattern.compile(globToRegex(glob));

        List<String> matches = new ArrayList<>();
        store.forEach((key, entry) -> {
            if (!entry.isExpired() && pattern.matcher(key).matches()) {
                matches.add(key);
            }
        });

        synchronized (out) {
            out.write(("*" + matches.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
            for (String key : matches) {
                byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
                out.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8));
                out.write(bytes);
                out.write("\r\n".getBytes(StandardCharsets.UTF_8));
            }
        }
    }

    private static String globToRegex(String glob) {
        StringBuilder sb = new StringBuilder("^");
        for (char c : glob.toCharArray()) {
            switch (c) {
                case '*' -> sb.append(".*");
                case '?' -> sb.append(".");
                case '.' -> sb.append("\\.");
                case '\\' -> sb.append("\\\\");
                default -> sb.append(Pattern.quote(String.valueOf(c)));
            }
        }
        return sb.append("$").toString();
    }

    private static void handleDel(List<String> command, OutputStream out, boolean persist) throws IOException {
        if (command.size() < 2) {
            if (out != null) writeError(out, "wrong number of arguments for 'del' command");
            return;
        }
        long deleted = 0;
        for (int i = 1; i < command.size(); i++) {
            String key = command.get(i);
            if (getActiveEntry(key) != null && store.remove(key) != null) {
                deleted++;
            }
        }
        if (persist && deleted > 0) {
            appendAof(command);
        }
        if (out != null) {
            writeInteger(out, deleted);
        }
    }

    private static void appendAof(List<String> command) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("*").append(command.size()).append("\r\n");
        for (String arg : command) {
            byte[] bytes = arg.getBytes(StandardCharsets.UTF_8);
            sb.append("$").append(bytes.length).append("\r\n").append(arg).append("\r\n");
        }
        synchronized (aofLock) {
            aofWriter.write(sb.toString());
            aofWriter.flush();
        }
    }

    private static void loadAof() throws IOException {
        Path path = Path.of(AOF_FILE);
        if (!Files.exists(path)) {
            return;
        }
        int replayed = 0;
        try (BufferedInputStream in = new BufferedInputStream(Files.newInputStream(path))) {
            while (true) {
                List<String> command = readRespArray(in);
                if (command == null || command.isEmpty()) break;
                String cmd = command.get(0).toUpperCase();
                switch (cmd) {
                    case "SET" -> { handleSet(command, null, false); replayed++; }
                    case "DEL" -> { handleDel(command, null, false); replayed++; }
                    case "INCR" -> { handleIncr(command, null, false); replayed++; }
                }
            }
        }
        System.out.println("Loaded " + replayed + " commands from " + AOF_FILE);
    }

    private static Entry getActiveEntry(String key) {
        Entry entry = store.get(key);
        if (entry == null) return null;
        if (entry.isExpired()) {
            store.remove(key, entry);
            return null;
        }
        return entry;
    }

    private static List<String> readRespArray(BufferedInputStream in) throws IOException {
        String header = readLine(in);
        if (header == null) return null;

        if (!header.startsWith("*")) {
            return List.of(header.trim().split("\\s+"));
        }

        int count = Integer.parseInt(header.substring(1));
        List<String> args = new ArrayList<>(count);

        for (int i = 0; i < count; i++) {
            String lengthLine = readLine(in);
            if (lengthLine == null || !lengthLine.startsWith("$")) {
                throw new IOException("Expected bulk string length ($), got: " + lengthLine);
            }
            int length = Integer.parseInt(lengthLine.substring(1));
            byte[] data = in.readNBytes(length);
            args.add(new String(data, StandardCharsets.UTF_8));
            readLine(in);
        }
        return args;
    }

    private static String readLine(BufferedInputStream in) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int prev = -1;
        int curr;
        while ((curr = in.read()) != -1) {
            if (curr == '\n' && prev == '\r') {
                byte[] bytes = buffer.toByteArray();
                return new String(bytes, 0, bytes.length - 1, StandardCharsets.UTF_8);
            }
            buffer.write(curr);
            prev = curr;
        }
        return buffer.size() == 0 ? null : buffer.toString(StandardCharsets.UTF_8);
    }

    private static void writeBulkString(OutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        synchronized (out) {
            out.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8));
            out.write(bytes);
            out.write("\r\n".getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void writeInteger(OutputStream out, long value) throws IOException {
        synchronized (out) {
            out.write((":" + value + "\r\n").getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void writeError(OutputStream out, String message) throws IOException {
        synchronized (out) {
            out.write(("-ERR " + message + "\r\n").getBytes(StandardCharsets.UTF_8));
        }
    }
}
