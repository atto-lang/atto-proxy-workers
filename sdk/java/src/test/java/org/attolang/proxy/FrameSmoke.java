package org.attolang.proxy;
import java.io.*;
import java.util.Arrays;
public class FrameSmoke {public static void main(String[] args)throws Exception{var out=new ByteArrayOutputStream();byte[] p={123,125};Frame.write(out,p);if(!Arrays.equals(p,Frame.read(new ByteArrayInputStream(out.toByteArray()))))throw new AssertionError();try{Frame.read(new ByteArrayInputStream(new byte[4]));throw new AssertionError();}catch(IOException expected){}}}
