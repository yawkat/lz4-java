package net.jpountz.fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;
import net.jpountz.lz4.LZ4Exception;
import net.jpountz.lz4.LZ4Factory;
import net.jpountz.lz4.LZ4SafeDecompressor;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class LZ4DecompressorTest {
  private static final int MAX_LEN = 1 << 16;

  private void test(FuzzedDataProvider data, LZ4Factory factory, boolean fast, boolean byteBuffer) {
    int destLen = data.consumeInt(0, MAX_LEN);
    int destOff = data.consumeInt(0, 16);
    int srcOff = data.consumeInt(0, 16);
    int srcOffEnd = data.consumeInt(0, 16);
    int srcKind = fast && byteBuffer ? data.consumeInt(0, 3) : 3;
    int destKind = fast && byteBuffer && data.consumeBoolean() ? 0 : 3;
    byte[] src = data.consumeRemainingAsBytes();
    if (srcOff > 0 || srcOffEnd > 0) {
      byte[] oldSrc = src;
      src = new byte[src.length + srcOff + srcOffEnd];
      System.arraycopy(oldSrc, 0, src, srcOff, oldSrc.length);
    }

    try {
      if (byteBuffer) {
        ByteBuffer srcBuf = toBuffer(src, srcKind);
        ByteBuffer destBuf = toBuffer(new byte[destOff + destLen], destKind);
        if (fast) {
          srcBuf.limit(src.length - srcOffEnd);
          int n = factory.fastDecompressor().decompress(srcBuf, srcOff, destBuf, destOff, destLen);
          assertTrue(n <= srcBuf.limit() - srcOff);
        } else {
          factory.safeDecompressor().decompress(srcBuf, srcOff, src.length - srcOffEnd - srcOff, destBuf, destOff, destLen);
        }
      } else {
        // For byte[], we decompress twice with different prior data in the output array, and compare the results. This
        // makes sure no uninitialized data remains.
        byte[] dest1 = new byte[destOff + destLen];
        byte[] dest2 = new byte[destOff + destLen];
        Arrays.fill(dest2, (byte) 'x');
        if (fast) {
          int n1 = factory.fastDecompressor().decompress(src, srcOff, dest1, destOff, destLen);
          int n2 = factory.fastDecompressor().decompress(src, srcOff, dest2, destOff, destLen);
          assertEquals(n1, n2);
          assertArrayEquals(Arrays.copyOfRange(dest1, destOff, destOff + destLen), Arrays.copyOfRange(dest2, destOff, destOff + destLen));
        } else {
          int n1 = factory.safeDecompressor().decompress(src, srcOff, src.length - srcOffEnd - srcOff, dest1, destOff);
          int n2 = factory.safeDecompressor().decompress(src, srcOff, src.length - srcOffEnd - srcOff, dest2, destOff);
          assertEquals(n1, n2);
          assertArrayEquals(Arrays.copyOfRange(dest1, destOff, destOff + n1), Arrays.copyOfRange(dest2, destOff, destOff + n2));
        }
      }
    } catch (LZ4Exception ignored) {
    }
  }

  // Linked blocks: the input may also reference the prefixLen bytes before the output. Decompresses twice, with
  // different data before the prefix and after the output, and compares: the decompressor must not read them.
  private void testPrefix(FuzzedDataProvider data, LZ4Factory factory) {
    // up to twice the 64 KB window, so that liblz4 takes both of its prefix paths
    int prefixLen = data.consumeInt(0, 1 << 17);
    int garbageLen = data.consumeInt(0, 16);
    int destLen = data.consumeInt(0, MAX_LEN);
    byte seed = data.consumeByte();
    byte[] src = data.consumeRemainingAsBytes();
    int destOff = garbageLen + prefixLen;
    byte[] dest1 = new byte[destOff + destLen];
    byte[] dest2 = new byte[destOff + destLen];
    Arrays.fill(dest2, (byte) 'x');
    for (int i = 0; i < prefixLen; i++) {
      dest1[garbageLen + i] = dest2[garbageLen + i] = (byte) (seed + i * 31);
    }
    LZ4SafeDecompressor decompressor = factory.safeDecompressor();
    int n1;
    try {
      n1 = decompressor.decompressWithPrefix(src, 0, src.length, dest1, destOff, destLen, prefixLen);
    } catch (LZ4Exception e) {
      n1 = -1;
    }
    int n2;
    try {
      n2 = decompressor.decompressWithPrefix(src, 0, src.length, dest2, destOff, destLen, prefixLen);
    } catch (LZ4Exception e) {
      n2 = -1;
    }
    assertEquals(n1, n2);
    if (n1 >= 0) {
      assertArrayEquals(Arrays.copyOfRange(dest1, destOff, destOff + n1), Arrays.copyOfRange(dest2, destOff, destOff + n2));
    }
    // the prefix, and what comes before it, is never written to
    assertPrefixUnchanged(dest1, garbageLen, prefixLen, (byte) 0, seed);
    assertPrefixUnchanged(dest2, garbageLen, prefixLen, (byte) 'x', seed);
  }

  private static void assertPrefixUnchanged(byte[] dest, int garbageLen, int prefixLen, byte garbage, byte seed) {
    for (int i = 0; i < garbageLen; i++) {
      assertEquals(garbage, dest[i]);
    }
    for (int i = 0; i < prefixLen; i++) {
      assertEquals((byte) (seed + i * 31), dest[garbageLen + i]);
    }
  }

  // A heap buffer, with or without an array offset, a read-only heap buffer, or a direct buffer, holding b
  private static ByteBuffer toBuffer(byte[] b, int kind) {
    final ByteBuffer buf;
    switch (kind) {
      case 0:
        return ByteBuffer.wrap(b.clone());
      case 1: {
        final ByteBuffer parent = ByteBuffer.allocate(b.length + 5);
        parent.position(5);
        buf = parent.slice();
        break;
      }
      case 2:
        return ByteBuffer.wrap(b.clone()).asReadOnlyBuffer();
      default:
        buf = ByteBuffer.allocateDirect(b.length);
    }
    buf.put(b).clear();
    return buf;
  }

  // The ByteBuffer variant, with various kinds of buffers: must give the same result as the byte[] variant of the
  // same implementation (liblz4 accepts some blocks that the Java implementations reject), without
  // reading the data before the prefix and after the output, which differ.
  private void testPrefixByteBuffer(FuzzedDataProvider data, LZ4Factory factory) {
    int prefixLen = data.consumeInt(0, 1 << 17);
    int garbageLen = data.consumeInt(0, 16);
    int destLen = data.consumeInt(0, MAX_LEN);
    byte seed = data.consumeByte();
    int srcKind = data.consumeInt(0, 3);
    int destKind = data.consumeInt(0, 2);
    if (destKind == 2) {
      destKind = 3; // direct, not read-only
    }
    byte[] src = data.consumeRemainingAsBytes();
    int destOff = garbageLen + prefixLen;
    byte[] dest1 = new byte[destOff + destLen];
    byte[] dest2 = new byte[destOff + destLen];
    Arrays.fill(dest2, (byte) 'x');
    for (int i = 0; i < prefixLen; i++) {
      dest1[garbageLen + i] = dest2[garbageLen + i] = (byte) (seed + i * 31);
    }
    ByteBuffer srcBuf = toBuffer(src, srcKind);
    ByteBuffer destBuf = toBuffer(dest2, destKind);
    LZ4SafeDecompressor decompressor = factory.safeDecompressor();
    int n1;
    try {
      n1 = decompressor.decompressWithPrefix(src, 0, src.length, dest1, destOff, destLen, prefixLen);
    } catch (LZ4Exception e) {
      n1 = -1;
    }
    int n2;
    try {
      n2 = decompressor.decompressWithPrefix(srcBuf, 0, src.length, destBuf, destOff, destLen, prefixLen);
    } catch (LZ4Exception e) {
      n2 = -1;
    }
    assertEquals(n1, n2);
    assertEquals(0, srcBuf.position());
    assertEquals(0, destBuf.position());
    byte[] out2 = new byte[dest2.length];
    destBuf.duplicate().get(out2);
    if (n1 >= 0) {
      assertArrayEquals(Arrays.copyOfRange(dest1, destOff, destOff + n1), Arrays.copyOfRange(out2, destOff, destOff + n2));
    }
    assertPrefixUnchanged(dest1, garbageLen, prefixLen, (byte) 0, seed);
    assertPrefixUnchanged(out2, garbageLen, prefixLen, (byte) 'x', seed);
  }

  @FuzzTest
  public void safe_prefix_bytebuffer(FuzzedDataProvider provider) {
    testPrefixByteBuffer(provider, LZ4Factory.safeInstance());
  }

  @FuzzTest
  public void unsafe_prefix_bytebuffer(FuzzedDataProvider provider) {
    testPrefixByteBuffer(provider, LZ4Factory.unsafeInsecureInstance());
  }

  @FuzzTest
  public void native_prefix_bytebuffer(FuzzedDataProvider provider) {
    testPrefixByteBuffer(provider, LZ4Factory.nativeInstance());
  }

  @FuzzTest
  public void safe_prefix(FuzzedDataProvider provider) {
    testPrefix(provider, LZ4Factory.safeInstance());
  }

  @FuzzTest
  public void unsafe_prefix(FuzzedDataProvider provider) {
    testPrefix(provider, LZ4Factory.unsafeInsecureInstance());
  }

  @FuzzTest
  public void native_prefix(FuzzedDataProvider provider) {
    testPrefix(provider, LZ4Factory.nativeInstance());
  }

  @FuzzTest
  public void safe_safe_array(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.safeInstance(), false, false);
  }

  @FuzzTest
  public void safe_fast_array(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.safeInstance(), true, false);
  }

  @FuzzTest
  public void unsafe_safe_array(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.unsafeInsecureInstance(), false, false);
  }

  @FuzzTest
  public void unsafe_fast_array(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.unsafeInsecureInstance(), true, false);
  }

  @FuzzTest
  public void native_safe_array(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.nativeInsecureInstance(), false, false);
  }

  @FuzzTest
  public void native_fast_array(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.nativeInsecureInstance(), true, false);
  }

  @FuzzTest
  public void safe_safe_bytebuffer(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.safeInstance(), false, true);
  }

  @FuzzTest
  public void safe_fast_bytebuffer(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.safeInstance(), true, true);
  }

  @FuzzTest
  public void unsafe_safe_bytebuffer(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.unsafeInsecureInstance(), false, true);
  }

  @FuzzTest
  public void unsafe_fast_bytebuffer(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.unsafeInsecureInstance(), true, true);
  }

  @FuzzTest
  public void native_safe_bytebuffer(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.nativeInsecureInstance(), false, true);
  }

  @FuzzTest
  public void native_fast_bytebuffer(FuzzedDataProvider provider) {
    test(provider, LZ4Factory.nativeInsecureInstance(), true, true);
  }
}
