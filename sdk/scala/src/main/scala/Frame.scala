package atto.proxy
import java.io.*
object Frame {
 val Max = 1 << 20
 def read(in: InputStream): Array[Byte] = {
  val d = new DataInputStream(in); val n = d.readInt()
  if (n <= 0 || n > Max) throw new IOException("length")
  val b = new Array[Byte](n); d.readFully(b); b
 }
 def write(out: OutputStream, b: Array[Byte]): Unit = {
  if (b.isEmpty || b.length > Max) throw new IOException("length")
  val d = new DataOutputStream(out); d.writeInt(b.length); d.write(b)
 }
}
