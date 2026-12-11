package net.jpountz.fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;
import net.jpountz.lz4.*;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class LZ4CompressorTest {
  private static final int MAX_LEN = 1 << 16;

  private void testArray(FuzzedDataProvider data, LZ4Compressor compressor) {
    int destOff = data.consumeInt(0, 16);
    int maxDestLen = data.consumeInt(0, MAX_LEN);
    int srcOff = data.consumeInt(0, 16);
    int srcOffEnd = data.consumeInt(0, 16);
    int requestedSrcLen = data.consumeInt(0, MAX_LEN);
    byte[] content = data.consumeRemainingAsBytes();
    int srcLen = Math.min(requestedSrcLen, content.length);

    byte[] src = new byte[srcOff + srcLen + srcOffEnd];
    if (srcLen > 0) {
      System.arraycopy(content, 0, src, srcOff, srcLen);
    }
    byte[] dest = new byte[destOff + maxDestLen];

    try {
      compressor.compress(src, srcOff, srcLen, dest, destOff, maxDestLen);
    } catch (LZ4Exception ignored) {
    }
  }

  private void testByteBuffer(FuzzedDataProvider data, LZ4Compressor compressor) {
    int destOff = data.consumeInt(0, 16);
    int maxDestLen = data.consumeInt(0, MAX_LEN);
    int srcOff = data.consumeInt(0, 16);
    int srcOffEnd = data.consumeInt(0, 16);
    int requestedSrcLen = data.consumeInt(0, MAX_LEN);
    byte[] content = data.consumeRemainingAsBytes();
    int srcLen = Math.min(requestedSrcLen, content.length);

    ByteBuffer srcBuf = ByteBuffer.allocateDirect(srcOff + srcLen + srcOffEnd);
    if (srcLen > 0) {
      srcBuf.position(srcOff);
      srcBuf.put(content, 0, srcLen);
    }
    ByteBuffer destBuf = ByteBuffer.allocateDirect(destOff + maxDestLen);

    try {
      compressor.compress(srcBuf, srcOff, srcLen, destBuf, destOff, maxDestLen);
    } catch (LZ4Exception ignored) {
    }
  }

  // Compresses with a prefix from a byte array and from direct buffers, and checks that both outputs are the same and
  // decompress with the same prefix. The data before the prefix repeats the input, so that a compressor that
  // references it produces blocks that decompressWithPrefix rejects.
  private void testPrefix(FuzzedDataProvider data, LZ4Compressor compressor) {
    // up to twice the 64 KB window
    int prefixLen = data.consumeInt(0, 1 << 17);
    byte seed = data.consumeByte();
    byte[] content = data.consumeRemainingAsBytes();
    int srcLen = content.length;
    int before = srcLen;
    int srcOff = before + prefixLen;
    byte[] src = new byte[srcOff + srcLen];
    System.arraycopy(content, 0, src, 0, before);
    for (int i = 0; i < prefixLen; i++) {
      // repetitive, with the input mixed in, so that it is referenced
      src[before + i] = i < srcLen && (i & 64) == 0 ? content[i] : (byte) (seed + (i % 97));
    }
    System.arraycopy(content, 0, src, srcOff, srcLen);

    byte[] dest = new byte[compressor.maxCompressedLength(srcLen)];
    int n = compressor.compressWithPrefix(src, srcOff, srcLen, dest, 0, dest.length, prefixLen);
    ByteBuffer srcBuf = ByteBuffer.allocateDirect(src.length);
    srcBuf.put(src).clear();
    ByteBuffer destBuf = ByteBuffer.allocateDirect(dest.length);
    assertEquals(n, compressor.compressWithPrefix(srcBuf, srcOff, srcLen, destBuf, 0, dest.length, prefixLen));
    byte[] destFromBuffers = new byte[n];
    destBuf.get(destFromBuffers);
    assertArrayEquals(Arrays.copyOf(dest, n), destFromBuffers);

    byte[] restored = Arrays.copyOfRange(src, before, srcOff + srcLen);
    Arrays.fill(restored, prefixLen, restored.length, (byte) 0);
    LZ4SafeDecompressor decompressor = LZ4Factory.safeInstance().safeDecompressor();
    assertEquals(srcLen, decompressor.decompressWithPrefix(dest, 0, n, restored, prefixLen, srcLen, prefixLen));
    assertArrayEquals(content, Arrays.copyOfRange(restored, prefixLen, restored.length));
  }

  @FuzzTest
  public void safe_fast_prefix(FuzzedDataProvider provider) {
    testPrefix(provider, LZ4Factory.safeInstance().fastCompressor());
  }

  @FuzzTest
  public void unsafe_fast_prefix(FuzzedDataProvider provider) {
    testPrefix(provider, LZ4Factory.unsafeInsecureInstance().fastCompressor());
  }

  @FuzzTest
  public void native_fast_prefix(FuzzedDataProvider provider) {
    testPrefix(provider, LZ4Factory.nativeInsecureInstance().fastCompressor());
  }

  @FuzzTest
  public void safe_high_prefix(FuzzedDataProvider provider) {
    testPrefix(provider, LZ4Factory.safeInstance().highCompressor());
  }

  @FuzzTest
  public void unsafe_high_prefix(FuzzedDataProvider provider) {
    testPrefix(provider, LZ4Factory.unsafeInsecureInstance().highCompressor());
  }

  @FuzzTest
  public void native_high_prefix(FuzzedDataProvider provider) {
    testPrefix(provider, LZ4Factory.nativeInsecureInstance().highCompressor());
  }

  // fastCompressor: array
  @FuzzTest
  public void safe_fast_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.safeInstance().fastCompressor());
  }

  @FuzzTest
  public void unsafe_fast_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.unsafeInsecureInstance().fastCompressor());
  }

  @FuzzTest
  public void native_fast_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.nativeInsecureInstance().fastCompressor());
  }

  // fastCompressor: bytebuffer
  @FuzzTest
  public void safe_fast_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.safeInstance().fastCompressor());
  }

  @FuzzTest
  public void unsafe_fast_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.unsafeInsecureInstance().fastCompressor());
  }

  @FuzzTest
  public void native_fast_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.nativeInsecureInstance().fastCompressor());
  }

  // highCompressor (levels 1, 9 (default), 17 (max)): array
  @FuzzTest
  public void safe_high_l1_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.safeInstance().highCompressor(1));
  }

  @FuzzTest
  public void unsafe_high_l1_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.unsafeInsecureInstance().highCompressor(1));
  }

  @FuzzTest
  public void native_high_l1_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.nativeInsecureInstance().highCompressor(1));
  }

  @FuzzTest
  public void safe_high_l9_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.safeInstance().highCompressor(9));
  }

  @FuzzTest
  public void unsafe_high_l9_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.unsafeInsecureInstance().highCompressor(9));
  }

  @FuzzTest
  public void native_high_l9_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.nativeInsecureInstance().highCompressor(9));
  }

  @FuzzTest
  public void safe_high_l17_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.safeInstance().highCompressor(17));
  }

  @FuzzTest
  public void unsafe_high_l17_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.unsafeInsecureInstance().highCompressor(17));
  }

  @FuzzTest
  public void native_high_l17_array(FuzzedDataProvider provider) {
    testArray(provider, LZ4Factory.nativeInsecureInstance().highCompressor(17));
  }

  // highCompressor (levels 1, 9, 17): bytebuffer
  @FuzzTest
  public void safe_high_l1_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.safeInstance().highCompressor(1));
  }

  @FuzzTest
  public void unsafe_high_l1_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.unsafeInsecureInstance().highCompressor(1));
  }

  @FuzzTest
  public void native_high_l1_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.nativeInsecureInstance().highCompressor(1));
  }

  @FuzzTest
  public void safe_high_l9_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.safeInstance().highCompressor(9));
  }

  @FuzzTest
  public void unsafe_high_l9_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.unsafeInsecureInstance().highCompressor(9));
  }

  @FuzzTest
  public void native_high_l9_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.nativeInsecureInstance().highCompressor(9));
  }

  @FuzzTest
  public void safe_high_l17_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.safeInstance().highCompressor(17));
  }

  @FuzzTest
  public void unsafe_high_l17_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.unsafeInsecureInstance().highCompressor(17));
  }

  @FuzzTest
  public void native_high_l17_bytebuffer(FuzzedDataProvider provider) {
    testByteBuffer(provider, LZ4Factory.nativeInsecureInstance().highCompressor(17));
  }

  // fastResetCompressor: array
  @FuzzTest
  public void native_fastReset_array(FuzzedDataProvider provider) {
    try (LZ4JNIFastResetCompressor compressor = LZ4Factory.nativeInstance().fastResetCompressor()) {
      testArray(provider, compressor);
    }
  }

  @FuzzTest
  public void native_fastReset_a9_array(FuzzedDataProvider provider) {
    try (LZ4JNIFastResetCompressor compressor = LZ4Factory.nativeInstance().fastResetCompressor(9)) {
      testArray(provider, compressor);
    }
  }

  @FuzzTest
  public void native_fastReset_a17_array(FuzzedDataProvider provider) {
    try (LZ4JNIFastResetCompressor compressor = LZ4Factory.nativeInstance().fastResetCompressor(17)) {
      testArray(provider, compressor);
    }
  }

  // fastResetCompressor: bytebuffer
  @FuzzTest
  public void native_fastReset_bytebuffer(FuzzedDataProvider provider) {
    try (LZ4JNIFastResetCompressor compressor = LZ4Factory.nativeInstance().fastResetCompressor()) {
      testByteBuffer(provider, compressor);
    }
  }

  @FuzzTest
  public void native_fastReset_a9_bytebuffer(FuzzedDataProvider provider) {
    try (LZ4JNIFastResetCompressor compressor = LZ4Factory.nativeInstance().fastResetCompressor(9)) {
      testByteBuffer(provider, compressor);
    }
  }

  @FuzzTest
  public void native_fastReset_a17_bytebuffer(FuzzedDataProvider provider) {
    try (LZ4JNIFastResetCompressor compressor = LZ4Factory.nativeInstance().fastResetCompressor(17)) {
      testByteBuffer(provider, compressor);
    }
  }

  // highFastResetCompressor: array
  @FuzzTest
  public void native_highFastReset_array(FuzzedDataProvider provider) {
    try (LZ4JNIHCFastResetCompressor compressor = LZ4Factory.nativeInstance().highFastResetCompressor()) {
      testArray(provider, compressor);
    }
  }

  @FuzzTest
  public void native_highFastReset_l1_array(FuzzedDataProvider provider) {
    try (LZ4JNIHCFastResetCompressor compressor = LZ4Factory.nativeInstance().highFastResetCompressor(1)) {
      testArray(provider, compressor);
    }
  }

  @FuzzTest
  public void native_highFastReset_l9_array(FuzzedDataProvider provider) {
    try (LZ4JNIHCFastResetCompressor compressor = LZ4Factory.nativeInstance().highFastResetCompressor(9)) {
      testArray(provider, compressor);
    }
  }

  @FuzzTest
  public void native_highFastReset_l17_array(FuzzedDataProvider provider) {
    try (LZ4JNIHCFastResetCompressor compressor = LZ4Factory.nativeInstance().highFastResetCompressor(17)) {
      testArray(provider, compressor);
    }
  }

  // highFastResetCompressor: bytebuffer
  @FuzzTest
  public void native_highFastReset_bytebuffer(FuzzedDataProvider provider) {
    try (LZ4JNIHCFastResetCompressor compressor = LZ4Factory.nativeInstance().highFastResetCompressor()) {
      testByteBuffer(provider, compressor);
    }
  }

  @FuzzTest
  public void native_highFastReset_l1_bytebuffer(FuzzedDataProvider provider) {
    try (LZ4JNIHCFastResetCompressor compressor = LZ4Factory.nativeInstance().highFastResetCompressor(1)) {
      testByteBuffer(provider, compressor);
    }
  }

  @FuzzTest
  public void native_highFastReset_l9_bytebuffer(FuzzedDataProvider provider) {
    try (LZ4JNIHCFastResetCompressor compressor = LZ4Factory.nativeInstance().highFastResetCompressor(9)) {
      testByteBuffer(provider, compressor);
    }
  }

  @FuzzTest
  public void native_highFastReset_l17_bytebuffer(FuzzedDataProvider provider) {
    try (LZ4JNIHCFastResetCompressor compressor = LZ4Factory.nativeInstance().highFastResetCompressor(17)) {
      testByteBuffer(provider, compressor);
    }
  }
}
