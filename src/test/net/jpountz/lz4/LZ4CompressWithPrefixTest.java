package net.jpountz.lz4;

/*
 * Copyright 2020 Adrien Grand and the lz4-java contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import net.jpountz.lz4.LZ4FrameOutputStream.BLOCKSIZE;
import net.jpountz.lz4.LZ4FrameOutputStream.FLG;
import net.jpountz.xxhash.XXHashFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.ReadOnlyBufferException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Compression with a prefix ({@link LZ4Compressor#compressWithPrefix}), and the linked blocks of
 * {@link LZ4FrameOutputStream} that use it. Everything compressed here is decompressed with
 * {@link LZ4SafeDecompressor#decompressWithPrefix} and the same prefix, which rejects matches before the prefix.
 */
public class LZ4CompressWithPrefixTest {

  private static final int WINDOW = 65535; // largest match offset

  private static final LZ4JNIFastResetCompressor FAST_RESET = LZ4Factory.nativeInstance().fastResetCompressor();
  private static final LZ4JNIHCFastResetCompressor HIGH_FAST_RESET = LZ4Factory.nativeInstance().highFastResetCompressor(4);

  static LZ4Compressor[] compressors() {
    final LZ4Compressor[] compressors = Arrays.copyOf(Instances.COMPRESSORS, Instances.COMPRESSORS.length + 4);
    // liblz4 uses its optimal parser from level 10
    compressors[compressors.length - 4] = LZ4Factory.nativeInstance().highCompressor(12);
    compressors[compressors.length - 3] = LZ4Factory.safeInstance().highCompressor(1);
    compressors[compressors.length - 2] = FAST_RESET;
    compressors[compressors.length - 1] = HIGH_FAST_RESET;
    return compressors;
  }

  @AfterAll
  static void closeCompressors() {
    FAST_RESET.close();
    HIGH_FAST_RESET.close();
  }

  enum BufferKind {
    ARRAY,
    HEAP,
    // heap buffers with a non-zero arrayOffset
    HEAP_SLICE,
    DIRECT,
    // a read-only heap source, which has no accessible array
    READ_ONLY_SRC
  }

  // Fast-reset compressors reject buffers that are neither array-backed nor direct, as for compress
  private static BufferKind[] kinds(LZ4Compressor compressor) {
    return compressor instanceof AbstractLZ4JNIFastResetCompressor
        ? new BufferKind[] {BufferKind.ARRAY, BufferKind.HEAP, BufferKind.HEAP_SLICE, BufferKind.DIRECT}
        : BufferKind.values();
  }

  private static ByteBuffer slice(byte[] b, int offset) {
    final ByteBuffer buf = ByteBuffer.allocate(b.length + offset);
    buf.position(offset);
    final ByteBuffer slice = buf.slice();
    slice.put(b).clear();
    return slice;
  }

  private static ByteBuffer direct(byte[] b) {
    final ByteBuffer buf = ByteBuffer.allocateDirect(b.length).order(ByteOrder.LITTLE_ENDIAN);
    buf.put(b).clear();
    return buf;
  }

  /**
   * Calls compressWithPrefix with the given kind of buffers and returns the compressed data. Checks that the source
   * and the positions and limits of ByteBuffers are unchanged.
   */
  private static byte[] compress(LZ4Compressor compressor, BufferKind kind, byte[] src, int srcOff, int srcLen,
      int prefixLen) {
    final byte[] srcCopy = src.clone();
    final byte[] dest = new byte[compressor.maxCompressedLength(srcLen) + 2];
    final int destOff = 2;
    final int maxDestLen = dest.length - destOff;
    final int n;
    if (kind == BufferKind.ARRAY) {
      n = compressor.compressWithPrefix(src, srcOff, srcLen, dest, destOff, maxDestLen, prefixLen);
    } else {
      final ByteBuffer srcBuf, destBuf;
      switch (kind) {
        case HEAP:
          srcBuf = ByteBuffer.wrap(src);
          destBuf = ByteBuffer.wrap(new byte[dest.length]);
          break;
        case HEAP_SLICE:
          srcBuf = slice(src, 3);
          destBuf = slice(new byte[dest.length], 5);
          break;
        case DIRECT:
          srcBuf = direct(src);
          destBuf = ByteBuffer.allocateDirect(dest.length);
          break;
        case READ_ONLY_SRC:
          srcBuf = ByteBuffer.wrap(src).asReadOnlyBuffer();
          destBuf = ByteBuffer.allocate(dest.length);
          break;
        default:
          throw new AssertionError(kind);
      }
      // the ranges lie within the limits, as documented
      srcBuf.position(1);
      destBuf.position(1);
      n = compressor.compressWithPrefix(srcBuf, srcOff, srcLen, destBuf, destOff, maxDestLen, prefixLen);
      assertEquals(1, srcBuf.position());
      assertEquals(src.length, srcBuf.limit());
      assertEquals(1, destBuf.position());
      assertEquals(dest.length, destBuf.limit());
      destBuf.clear();
      destBuf.get(dest);
    }
    assertArrayEquals(srcCopy, src);
    return Arrays.copyOfRange(dest, destOff, destOff + n);
  }

  /** Decompresses with liblz4 and the Java implementation, with the given prefix before the output. */
  private static byte[] decompress(byte[] compressed, byte[] prefix, int len) {
    byte[] result = null;
    for (LZ4SafeDecompressor decompressor : new LZ4SafeDecompressor[] {
        LZ4Factory.nativeInstance().safeDecompressor(), LZ4Factory.safeInstance().safeDecompressor()}) {
      final byte[] dest = Arrays.copyOf(prefix, prefix.length + len);
      final int n = decompressor.decompressWithPrefix(compressed, 0, compressed.length, dest, prefix.length, len,
          prefix.length);
      assertEquals(len, n, decompressor.toString());
      final byte[] decompressed = Arrays.copyOfRange(dest, prefix.length, dest.length);
      if (result != null) {
        assertArrayEquals(result, decompressed);
      }
      result = decompressed;
    }
    return result;
  }

  // Compressible data, with repetitions at all distances up to a bit more than the window
  private static byte[] data(Random rnd, int len) {
    final byte[] data = new byte[len];
    int i = 0;
    while (i < len) {
      final int n = Math.min(len - i, 1 + rnd.nextInt(300));
      final int distance = 1 + rnd.nextInt(WINDOW + 3000);
      if (distance <= i && rnd.nextInt(4) != 0) {
        for (int j = 0; j < n; j++) {
          data[i + j] = data[i + j - distance];
        }
      } else {
        for (int j = 0; j < n; j++) {
          data[i + j] = (byte) rnd.nextInt(4);
        }
      }
      i += n;
    }
    return data;
  }

  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("compressors")
  public void roundTripsWithPrefix(LZ4Compressor compressor) {
    final boolean slow = compressor instanceof LZ4HCJavaSafeCompressor || compressor instanceof LZ4HCJavaUnsafeCompressor;
    final Random rnd = new Random(1);
    for (int prefixLen : new int[] {0, 1, 4, 13, 1000, WINDOW, WINDOW + 1, WINDOW + 10000}) {
      for (int srcLen : new int[] {0, 1, 12, 13, 14, 100, 5000, 65536, slow ? 70000 : 300000}) {
        // the data before the prefix repeats the source, so that matches there would be found
        final byte[] content = data(rnd, prefixLen + srcLen);
        final int before = Math.min(srcLen, 5000) + 7;
        final byte[] src = new byte[before + prefixLen + srcLen + 5];
        System.arraycopy(content, prefixLen, src, 0, before - 7);
        System.arraycopy(content, 0, src, before, prefixLen + srcLen);
        final byte[] prefix = Arrays.copyOfRange(content, 0, prefixLen);
        final byte[] expected = Arrays.copyOfRange(content, prefixLen, prefixLen + srcLen);
        final BufferKind[] kinds = srcLen <= 5000 ? kinds(compressor) : new BufferKind[] {BufferKind.ARRAY};
        for (BufferKind kind : kinds) {
          final String message = compressor + " " + kind + " prefixLen=" + prefixLen + " srcLen=" + srcLen;
          final byte[] compressed = compress(compressor, kind, src, before + prefixLen, srcLen, prefixLen);
          assertArrayEquals(expected, decompress(compressed, prefix, srcLen), message);
          if (prefixLen > WINDOW) {
            // only the last 64 KiB are needed
            final byte[] window = Arrays.copyOfRange(prefix, prefixLen - WINDOW, prefixLen);
            assertArrayEquals(expected, decompress(compressed, window, srcLen), message);
          }
        }
      }
    }
  }

  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("compressors")
  public void prefixIsReferenced(LZ4Compressor compressor) {
    final Random rnd = new Random(2);
    final byte[] prefix = new byte[WINDOW];
    rnd.nextBytes(prefix);
    // repeats the prefix from its first byte, at the largest offset
    final byte[] src = Arrays.copyOf(prefix, WINDOW + 20000);
    System.arraycopy(prefix, 0, src, WINDOW, 20000);

    final byte[] withPrefix = compress(compressor, BufferKind.ARRAY, src, WINDOW, 20000, WINDOW);
    final byte[] withoutPrefix = compress(compressor, BufferKind.ARRAY, src, WINDOW, 20000, 0);
    assertTrue(withPrefix.length < 200, compressor + " " + withPrefix.length);
    assertTrue(withoutPrefix.length > 20000, compressor + " " + withoutPrefix.length);
    assertArrayEquals(Arrays.copyOf(prefix, 20000), decompress(withPrefix, prefix, 20000));
  }

  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("compressors")
  public void checksArguments(LZ4Compressor compressor) {
    final byte[] src = new byte[100];
    new Random(10).nextBytes(src);
    final byte[] dest = new byte[compressor.maxCompressedLength(100)];
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> compressor.compressWithPrefix(src, 10, 50, dest, 0, dest.length, 11));
    assertThrows(IllegalArgumentException.class,
        () -> compressor.compressWithPrefix(src, 10, 50, dest, 0, dest.length, -1));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> compressor.compressWithPrefix(ByteBuffer.wrap(src), 10, 50, ByteBuffer.wrap(dest), 0, dest.length, 11));
    assertThrows(IllegalArgumentException.class,
        () -> compressor.compressWithPrefix(ByteBuffer.wrap(src), 10, 50, ByteBuffer.wrap(dest), 0, dest.length, -1));
    // direct, which all implementations accept
    assertThrows(ReadOnlyBufferException.class, () -> compressor.compressWithPrefix(ByteBuffer.wrap(src), 10, 50,
        ByteBuffer.allocateDirect(dest.length).asReadOnlyBuffer(), 0, dest.length, 10));
    assertThrows(LZ4Exception.class, () -> compressor.compressWithPrefix(src, 10, 90, dest, 0, 10, 10));
    if (compressor instanceof AbstractLZ4JNIFastResetCompressor) {
      assertThrows(IllegalArgumentException.class, () -> compressor.compressWithPrefix(
          ByteBuffer.wrap(src).asReadOnlyBuffer(), 10, 50, ByteBuffer.wrap(dest), 0, dest.length, 10));
    }
  }

  @Test
  public void fastResetCompressorsStayUsable() {
    final byte[] src = data(new Random(3), 50000);
    for (AbstractLZ4JNIFastResetCompressor compressor : new AbstractLZ4JNIFastResetCompressor[] {
        LZ4Factory.nativeInstance().fastResetCompressor(), LZ4Factory.nativeInstance().highFastResetCompressor()}) {
      final byte[] before = compressor.compress(src, 30000, 20000);
      compress(compressor, BufferKind.ARRAY, src, 30000, 20000, 30000);
      assertArrayEquals(before, compressor.compress(src, 30000, 20000), compressor.toString());
      compressor.close();
      assertThrows(IllegalStateException.class,
          () -> compressor.compressWithPrefix(src, 30000, 20000, new byte[30000], 0, 30000, 30000));
    }
  }

  @Test
  public void withoutNativePrefixSupport() {
    // as with an older native library on java.library.path, which lacks LZ4_compress_fast_continue
    LZ4JNIPrefixCompression.NO_NATIVE_PREFIX = true;
    try {
      final byte[] src = data(new Random(4), 30000);
      final byte[] prefix = Arrays.copyOf(src, 10000);
      for (LZ4Compressor compressor : compressors()) {
        for (BufferKind kind : kinds(compressor)) {
          final byte[] compressed = compress(compressor, kind, src, 10000, 20000, 10000);
          assertArrayEquals(Arrays.copyOfRange(src, 10000, 30000), decompress(compressed, prefix, 20000),
              compressor + " " + kind);
        }
      }
    } finally {
      LZ4JNIPrefixCompression.NO_NATIVE_PREFIX = false;
    }
  }

  // A compressor written before compressWithPrefix existed
  private static final class LegacyCompressor extends LZ4Compressor {
    private final LZ4Compressor delegate = LZ4Factory.safeInstance().fastCompressor();

    @Override
    public int compress(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen) {
      return delegate.compress(src, srcOff, srcLen, dest, destOff, maxDestLen);
    }

    @Override
    public int compress(ByteBuffer src, int srcOff, int srcLen, ByteBuffer dest, int destOff, int maxDestLen) {
      return delegate.compress(src, srcOff, srcLen, dest, destOff, maxDestLen);
    }
  }

  @Test
  public void subclassesWithoutPrefixSupportRejectAPrefix() throws IOException {
    final LZ4Compressor legacy = new LegacyCompressor();
    final byte[] src = data(new Random(5), 1000);
    final byte[] dest = new byte[2000];
    assertThrows(LZ4Exception.class, () -> legacy.compressWithPrefix(src, 10, 990, dest, 0, 2000, 1));
    assertThrows(LZ4Exception.class,
        () -> legacy.compressWithPrefix(ByteBuffer.wrap(src), 10, 990, ByteBuffer.wrap(dest), 0, 2000, 1));
    assertThrows(ArrayIndexOutOfBoundsException.class, () -> legacy.compressWithPrefix(src, 10, 990, dest, 0, 2000, 11));
    final int n = legacy.compressWithPrefix(src, 10, 990, dest, 0, 2000, 0);
    assertArrayEquals(Arrays.copyOfRange(src, 10, 1000), decompress(Arrays.copyOf(dest, n), new byte[0], 990));

    // independent blocks need no prefix, linked blocks fail from the second block
    final byte[] data = data(new Random(6), 100000);
    assertArrayEquals(data, readFrame(writeFrame(data, legacy, BLOCKSIZE.SIZE_64KB, 0, FLG.Bits.BLOCK_INDEPENDENCE)));
    assertThrows(LZ4Exception.class, () -> writeFrame(data, legacy, BLOCKSIZE.SIZE_64KB, 0));
  }

  /** Writes a frame in chunks of up to flushEvery bytes, followed by a flush, or in one write if 0. */
  private static byte[] writeFrame(byte[] data, LZ4Compressor compressor, BLOCKSIZE blockSize, int flushEvery,
      FLG.Bits... bits) throws IOException {
    final ByteArrayOutputStream frame = new ByteArrayOutputStream();
    try (OutputStream os = new LZ4FrameOutputStream(frame, blockSize, data.length, compressor,
        XXHashFactory.fastestInstance().hash32(), bits)) {
      if (flushEvery == 0) {
        os.write(data);
      } else {
        final Random rnd = new Random(data.length);
        for (int off = 0; off < data.length; ) {
          final int n = Math.min(data.length - off, 1 + rnd.nextInt(flushEvery));
          if (n == 1) {
            os.write(data[off]);
          } else {
            os.write(data, off, n);
          }
          os.flush();
          off += n;
        }
      }
    }
    return frame.toByteArray();
  }

  private static byte[] readFrame(byte[] frame) throws IOException {
    try (InputStream is = new LZ4FrameInputStream(new ByteArrayInputStream(frame))) {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      final byte[] buf = new byte[8192];
      for (int n; (n = is.read(buf)) != -1; ) {
        out.write(buf, 0, n);
      }
      return out.toByteArray();
    }
  }

  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("compressors")
  public void writesLinkedFrames(LZ4Compressor compressor) throws IOException {
    final byte[] data = data(new Random(7), 1 << 20);
    final FLG.Bits[][] bitSets = {
        {}, {FLG.Bits.CONTENT_CHECKSUM, FLG.Bits.BLOCK_CHECKSUM}, {FLG.Bits.CONTENT_SIZE}};
    for (BLOCKSIZE blockSize : BLOCKSIZE.values()) {
      final FLG.Bits[] bits = bitSets[blockSize.ordinal() % bitSets.length];
      for (int flushEvery : new int[] {0, 3000, 200000}) {
        final String message = compressor + " " + blockSize + " " + Arrays.toString(bits) + " " + flushEvery;
        final byte[] frame = writeFrame(data, compressor, blockSize, flushEvery, bits);
        assertEquals(0, frame[4] & 0x20, "linked blocks expected");
        assertArrayEquals(data, readFrame(frame), message);
      }
    }
  }

  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("compressors")
  public void writesTinyLinkedBlocks(LZ4Compressor compressor) throws IOException {
    // blocks too small to search for matches (up to 12 bytes), over moves of the window, then a full one
    final byte[] data = data(new Random(11), 400000);
    final ByteArrayOutputStream frame = new ByteArrayOutputStream();
    try (OutputStream os = new LZ4FrameOutputStream(frame, BLOCKSIZE.SIZE_64KB, -1, compressor,
        XXHashFactory.fastestInstance().hash32())) {
      final Random rnd = new Random(12);
      int off = 0;
      while (off < 300000) {
        final int n = 1 + rnd.nextInt(12);
        os.write(data, off, n);
        os.flush();
        off += n;
      }
      os.write(data, off, data.length - off);
    }
    assertArrayEquals(data, readFrame(frame.toByteArray()), compressor.toString());
  }

  @Test
  public void writesLinkedFramesWithoutNativeSupport() throws IOException {
    LZ4JNIPrefixCompression.NO_NATIVE_PREFIX = true;
    try {
      final byte[] data = data(new Random(12), 300000);
      for (LZ4Compressor compressor : compressors()) {
        assertArrayEquals(data, readFrame(writeFrame(data, compressor, BLOCKSIZE.SIZE_64KB, 3000)), compressor.toString());
      }
    } finally {
      LZ4JNIPrefixCompression.NO_NATIVE_PREFIX = false;
    }
  }

  @ParameterizedTest(autoCloseArguments = false)
  @MethodSource("compressors")
  public void failedLinkedBlockStaysInHistory(LZ4Compressor compressor) {
    final byte[] data = data(new Random(14), 30000);
    final LZ4LinkedCompressor linked = compressor.linkedCompressor(1 << 16);
    try {
      final byte[] dest = new byte[compressor.maxCompressedLength(10000)];
      linked.compress(data, 0, 10000, dest, 0, dest.length);
      // too small for the second block, which still becomes history, as in liblz4
      assertThrows(LZ4Exception.class, () -> linked.compress(data, 10000, 10000, dest, 0, 10));
      final int n = linked.compress(data, 20000, 10000, dest, 0, dest.length);
      assertArrayEquals(Arrays.copyOfRange(data, 20000, 30000),
          decompress(Arrays.copyOf(dest, n), Arrays.copyOf(data, 20000), 10000), compressor.toString());
    } finally {
      linked.close();
    }
  }

  // Fails the first write after armed is set
  private static final class FailingOutputStream extends ByteArrayOutputStream {
    boolean armed;

    @Override
    public synchronized void write(byte[] b, int off, int len) {
      if (armed) {
        armed = false;
        throw new IllegalStateException("write failed");
      }
      super.write(b, off, len);
    }
  }

  @Test
  public void linkedFrameStopsAfterAFailedBlock() throws IOException {
    final byte[] data = data(new Random(15), 100000);
    final FailingOutputStream out = new FailingOutputStream();
    final LZ4FrameOutputStream os = new LZ4FrameOutputStream(out, BLOCKSIZE.SIZE_64KB, -1,
        LZ4Factory.nativeInstance().fastCompressor(), XXHashFactory.fastestInstance().hash32());
    os.write(data, 0, 50000);
    os.flush();
    os.write(data, 50000, 50000);
    out.armed = true;
    assertThrows(IllegalStateException.class, os::flush);
    // the block is in the history of the next blocks, but the reader didn't get it
    assertThrows(IOException.class, os::flush);
    assertThrows(IOException.class, () -> os.write(data, 0, 10));
    assertThrows(IOException.class, os::close);
    assertThrows(IOException.class, () -> os.write(1));
  }

  @Test
  public void closedNativeLinkedCompressorThrows() {
    final LZ4LinkedCompressor linked = LZ4Factory.nativeInstance().fastCompressor().linkedCompressor(1 << 16);
    assertTrue(linked instanceof LZ4JNILinkedCompressor);
    final byte[] src = data(new Random(13), 1000);
    final byte[] dest = new byte[2000];
    linked.compress(src, 0, src.length, dest, 0, dest.length);
    linked.close();
    linked.close();
    assertThrows(IllegalStateException.class, () -> linked.compress(src, 0, src.length, dest, 0, dest.length));
  }

  @Test
  public void linkedFramesAreSmaller() throws IOException {
    final byte[] data = data(new Random(8), 1 << 20);
    final LZ4Compressor compressor = LZ4Factory.fastestInstance().fastCompressor();
    for (int flushEvery : new int[] {0, 3000}) {
      final int linked = writeFrame(data, compressor, BLOCKSIZE.SIZE_64KB, flushEvery).length;
      final int independent = writeFrame(data, compressor, BLOCKSIZE.SIZE_64KB, flushEvery,
          FLG.Bits.BLOCK_INDEPENDENCE).length;
      assertTrue(linked < independent * 0.8, flushEvery + ": " + linked + " vs " + independent);
    }
  }

  private static boolean hasLz4Cli() {
    try {
      return new ProcessBuilder("lz4", "-V").redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD)
          .start().waitFor() == 0;
    } catch (IOException | InterruptedException e) {
      return false;
    }
  }

  @Test
  public void lz4CliDecodesLinkedFrames() throws IOException, InterruptedException {
    final boolean cli = hasLz4Cli();
    // CI must run this test, like LZ4FrameIOStreamTest
    assertFalse(!cli && "true".equals(System.getenv("CI")), "lz4 CLI not available");
    Assumptions.assumeTrue(cli);
    final byte[] data = data(new Random(9), 3 << 20);
    final File in = Files.createTempFile("lz4linked", ".lz4").toFile();
    final File out = Files.createTempFile("lz4linked", ".dat").toFile();
    try {
      for (LZ4Compressor compressor : new LZ4Compressor[] {
          LZ4Factory.nativeInstance().fastCompressor(), LZ4Factory.safeInstance().highCompressor()}) {
        for (BLOCKSIZE blockSize : new BLOCKSIZE[] {BLOCKSIZE.SIZE_64KB, BLOCKSIZE.SIZE_4MB}) {
          Files.write(in.toPath(), writeFrame(data, compressor, blockSize, 100000, FLG.Bits.CONTENT_CHECKSUM));
          final ProcessBuilder pb = new ProcessBuilder("lz4", "-d", "-q", "-f", in.getAbsolutePath(),
              out.getAbsolutePath()).inheritIO();
          assertEquals(0, pb.start().waitFor(), compressor + " " + blockSize);
          assertArrayEquals(data, Files.readAllBytes(out.toPath()), compressor + " " + blockSize);
        }
      }
    } finally {
      in.delete();
      out.delete();
    }
  }
}
