package org.attolang.proxy;

/** Single-owner cumulative byte-credit window. All long values are unsigned. */
public final class Credit {
    private final long window;
    private long sent, acked;
    private boolean closed;
    public Credit(long window) { this.window = window; }
    public boolean reserve(long n) {
        if (closed || n == 0 || Long.compareUnsigned(n, window - outstanding()) > 0
                || Long.compareUnsigned(n, ~sent) > 0) return false;
        sent += n;
        return true;
    }
    public boolean ack(long offset) {
        if (closed || Long.compareUnsigned(offset, acked) < 0
                || Long.compareUnsigned(offset, sent) > 0) return false;
        acked = offset;
        return true;
    }
    public void close() { closed = true; }
    public long outstanding() { return sent - acked; }
}
