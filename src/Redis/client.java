package Redis;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.*;

public class client {

    public static void main(String[] args) {
        String host = "127.0.0.1";
        int port = 6379;

        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("-h") && i + 1 < args.length) host = args[++i];
            if (args[i].equals("-p") && i + 1 < args.length) port = Integer.parseInt(args[++i]);
        }

        try (
                Socket socket = new Socket(host, port);
                InputStream in = socket.getInputStream();
                OutputStream out = socket.getOutputStream();
                Scanner scanner = new Scanner(System.in)
        ) {
            System.out.println("Connected to Full-Fledged Java Redis at " + host + ":" + port);
            System.out.println("Supports: Strings, Lists, Hashes, Sets, ZSets, MULTI/EXEC, PUB/SUB, AUTH, INFO\n");

            while (true) {
                System.out.print(host + ":" + port + "> ");
                if (!scanner.hasNextLine()) break;

                String input = scanner.nextLine().trim();
                if (input.isEmpty()) continue;
                if (input.equalsIgnoreCase("exit") || input.equalsIgnoreCase("quit")) {
                    System.out.println("Bye!");
                    break;
                }

                List<String> tokens = parseCommandLine(input);
                if (tokens.isEmpty()) continue;

                out.write(encodeRespArray(tokens));
                out.flush();

                // Enter continuous Pub/Sub listener mode if user runs SUBSCRIBE
                if (tokens.get(0).equalsIgnoreCase("SUBSCRIBE")) {
                    System.out.println("Reading messages... (Press Ctrl+C to exit Pub/Sub mode)");
                    for (int i = 1; i < tokens.size(); i++) {
                        System.out.println(readRespReply(in));
                    }
                    while (true) {
                        System.out.println(readRespReply(in));
                    }
                } else {
                    System.out.println(readRespReply(in));
                }
            }

        } catch (IOException e) {
            System.err.println("Connection error at " + host + ":" + port + " -> " + e.getMessage());
        }
    }

    private static List<String> parseCommandLine(String line) {
        List<String> tokens = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        char quoteChar = 0;

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (inQuotes) {
                if (c == quoteChar) inQuotes = false;
                else current.append(c);
            } else {
                if (c == '"' || c == '\'') {
                    inQuotes = true;
                    quoteChar = c;
                } else if (Character.isWhitespace(c)) {
                    if (current.length() > 0) {
                        tokens.add(current.toString());
                        current.setLength(0);
                    }
                } else {
                    current.append(c);
                }
            }
        }
        if (current.length() > 0) tokens.add(current.toString());
        return tokens;
    }

    private static byte[] encodeRespArray(List<String> args) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        buf.write(("*" + args.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
        for (String arg : args) {
            byte[] bytes = arg.getBytes(StandardCharsets.UTF_8);
            buf.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8));
            buf.write(bytes);
            buf.write("\r\n".getBytes(StandardCharsets.UTF_8));
        }
        return buf.toByteArray();
    }

    private static String readRespReply(InputStream in) throws IOException {
        int prefix = in.read();
        if (prefix == -1) throw new IOException("Server closed connection");

        switch (prefix) {
            case '+':
                return readLineCRLF(in);
            case '-':
                return "(error) " + readLineCRLF(in);
            case ':':
                return "(integer) " + readLineCRLF(in);
            case '$':
                int len = Integer.parseInt(readLineCRLF(in));
                if (len == -1) return "(nil)";
                byte[] data = in.readNBytes(len);
                readLineCRLF(in);
                return "\"" + new String(data, StandardCharsets.UTF_8) + "\"";
            case '*':
                int count = Integer.parseInt(readLineCRLF(in));
                if (count == -1) return "(nil)";
                if (count == 0) return "(empty array)";
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < count; i++) {
                    sb.append(i + 1).append(") ").append(readRespReply(in));
                    if (i < count - 1) sb.append("\n");
                }
                return sb.toString();
            default:
                return "Unknown reply prefix: " + (char) prefix;
        }
    }

    private static String readLineCRLF(InputStream in) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\r') {
                int next = in.read();
                if (next == '\n') break;
                line.write(b);
                if (next != -1) line.write(next);
            } else {
                line.write(b);
            }
        }
        return line.toString(StandardCharsets.UTF_8);
    }
}