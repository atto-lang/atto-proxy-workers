package org.attolang.proxy;
import java.io.*;
public final class Frame { public static final int MAX=1<<20; private Frame(){} public static byte[] read(InputStream in)throws IOException{var d=new DataInputStream(in);int n=d.readInt();if(n<=0||n>MAX)throw new IOException("length");byte[] b=new byte[n];d.readFully(b);return b;} public static void write(OutputStream out,byte[] b)throws IOException{if(b.length==0||b.length>MAX)throw new IOException("length");var d=new DataOutputStream(out);d.writeInt(b.length);d.write(b);} }
