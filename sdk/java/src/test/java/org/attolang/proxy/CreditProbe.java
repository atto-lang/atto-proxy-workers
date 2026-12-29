package org.attolang.proxy;
import java.util.Scanner;
public final class CreditProbe {
    public static void main(String[] args) {
        var input = new Scanner(System.in);
        Credit c = null;
        while (input.hasNext()) {
            String op = input.next();
            if (op.equals("new")) {
                c = new Credit(Long.parseUnsignedLong(input.next()));
                continue;
            }
            if (c == null) throw new IllegalStateException();
            boolean ok;
            switch (op) {
                case "reserve": ok = c.reserve(Long.parseUnsignedLong(input.next())); break;
                case "ack": ok = c.ack(Long.parseUnsignedLong(input.next())); break;
                case "close": c.close(); ok = true; break;
                default: throw new IllegalArgumentException(op);
            }
            System.out.println((ok ? "1" : "0") + " " + Long.toUnsignedString(c.outstanding()));
        }
    }
}
