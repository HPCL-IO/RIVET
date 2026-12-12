package io.hpcl.rivet;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

public final class Client implements Closeable {
    public record Cursor(byte[] epoch, long revision) {}
    public record Pair(Object key, Object value) {}
    public record BinaryMap(List<Pair> entries) {}
    public record Snapshot(Cursor cursor, BinaryMap values) {}
    public record Change(long revision, byte[] key, Object value) {}
    public record Batch(Cursor cursor, List<Change> rows) {}

    public static final class ServerError extends IOException {
        private static final long serialVersionUID = 1L;
        public ServerError(String message) { super(message); }
        public boolean lagged() { return getMessage().startsWith("LAGGED "); }
    }

    private final Socket socket;
    private final DataInputStream input;
    private final DataOutputStream output;
    private int remaining;

    public Client(Socket socket) throws IOException {
        this.socket = socket;
        try {
            input = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            output = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            output.write(new byte[]{82, 86, 84, 1});
            output.flush();
        } catch (IOException e) {
            socket.close();
            throw e;
        }
    }

    public static Client connect(String host, int port, int timeoutMillis) throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(host, port), timeoutMillis);
            socket.setSoTimeout(timeoutMillis);
            return new Client(socket);
        } catch (IOException e) {
            socket.close();
            throw e;
        }
    }

    @Override public void close() throws IOException { socket.close(); }

    private void consume(int n) throws IOException {
        if (n < 0 || n > remaining) throw new IOException("reply too large");
        remaining -= n;
    }

    private Object decode(int depth) throws IOException {
        if (depth > 32) throw new IOException("reply too deep");
        consume(1);
        int tag = input.readUnsignedByte();
        if (tag == 0) return null;
        if (tag == 3) { consume(8); return input.readLong(); }
        if (tag > 8) throw new IOException("unknown reply tag");
        consume(4);
        int n = input.readInt();
        if (tag == 1 || tag == 2 || tag == 4) {
            consume(n);
            byte[] data = new byte[n];
            input.readFully(data);
            if (tag == 4) return data;
            String text = new String(data, StandardCharsets.UTF_8);
            return tag == 1 ? text : new ServerError(text);
        }
        if (n < 0 || n > Math.min(remaining, 1 << 20)) throw new IOException("too many reply items");
        if (tag == 6) {
            List<Pair> pairs = new ArrayList<>();
            for (int i = 0; i < n; i++) pairs.add(new Pair(decode(depth + 1), decode(depth + 1)));
            return new BinaryMap(pairs);
        }
        List<Object> values = new ArrayList<>();
        for (int i = 0; i < n; i++) values.add(decode(depth + 1));
        return tag == 7 ? new LinkedHashSet<>(values) : values;
    }

    public Object call(String command, byte[]... args) throws IOException {
        byte[][] named = new byte[args.length + 1][];
        named[0] = command.getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        System.arraycopy(args, 0, named, 1, args.length);
        return call(0, named);
    }

    public synchronized Object call(int op, byte[]... args) throws IOException {
        if (op < 0 || op > 255 || (op == 0 && args.length == 0) || args.length > (op == 0 ? 4097 : 4096)) throw new IllegalArgumentException("invalid opcode or argument count");
        long size = 3;
        for (byte[] arg : args) size += 4L + arg.length;
        if (size > 16 << 20) throw new IllegalArgumentException("frame too large");
        Object reply;
        try {
            output.writeByte(op);
            output.writeShort(args.length);
            for (byte[] arg : args) {
                output.writeInt(arg.length);
                output.write(arg);
            }
            output.flush();
            remaining = 64 << 20;
            reply = decode(0);
        } catch (IOException e) {
            close();
            throw e;
        }
        if (reply instanceof ServerError error) throw error;
        return reply;
    }

    public Cursor cursor() throws IOException {
        List<?> row = (List<?>) call(65);
        return new Cursor((byte[]) row.get(0), (Long) row.get(1));
    }

    public Snapshot snapshot() throws IOException {
        List<?> row = (List<?>) call(82);
        return new Snapshot(new Cursor((byte[]) row.get(0), (Long) row.get(1)), (BinaryMap) row.get(2));
    }

    public Batch changes(Cursor cursor, int limit) throws IOException {
        List<?> items = null;
        String position = Long.toString(cursor.revision());
        for (int attempt = 0; attempt < 33; attempt++) {
            try {
                items = (List<?>) call(66, cursor.epoch(), position.getBytes(StandardCharsets.US_ASCII),
                    Integer.toString(limit).getBytes(StandardCharsets.US_ASCII));
                break;
            } catch (ServerError e) {
                String[] fields = e.getMessage().split(" ");
                if (fields.length != 3 || !fields[0].equals("HISTORY") || !fields[2].equals(position)) throw e;
                cursor = new Cursor(fields[1].getBytes(StandardCharsets.US_ASCII), cursor.revision());
            }
        }
        if (items == null) throw new IOException("too many database promotions");
        List<Change> rows = new ArrayList<>();
        long revision = cursor.revision();
        for (Object item : items) {
            List<?> row = (List<?>) item;
            revision = (Long) row.get(0);
            rows.add(new Change(revision, (byte[]) row.get(1), row.get(2)));
        }
        return new Batch(new Cursor(cursor.epoch(), revision), rows);
    }
}
