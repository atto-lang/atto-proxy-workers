package atto.proxy
import java.io.*
object FrameSmoke { def main(args: Array[String]): Unit = { val out = new ByteArrayOutputStream(); val p = Array[Byte](123,125); Frame.write(out,p); assert(Frame.read(new ByteArrayInputStream(out.toByteArray())).sameElements(p)); try { Frame.read(new ByteArrayInputStream(new Array[Byte](4))); throw new AssertionError() } catch { case _: IOException => () } } }
