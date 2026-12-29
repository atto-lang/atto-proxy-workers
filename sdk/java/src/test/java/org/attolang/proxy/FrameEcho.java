package org.attolang.proxy;
import java.io.IOException;
public final class FrameEcho {
 public static void main(String[] args) {
  try { byte[] p=Frame.read(System.in); Frame.write(System.out,p); System.out.flush(); if(System.out.checkError()) System.exit(3); }
  catch(IOException e) { System.exit(2); }
 }
}
