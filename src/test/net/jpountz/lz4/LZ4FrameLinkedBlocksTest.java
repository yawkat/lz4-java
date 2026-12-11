package net.jpountz.lz4;

/*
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

import net.jpountz.xxhash.XXHash32;
import net.jpountz.xxhash.XXHashFactory;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.ReadOnlyBufferException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Linked blocks (FLG.B.Indep = 0): matches may reference up to 64 KB of the data decoded before the block, in the same
 * frame. Frames are written by hand here, along with the data they decode to, or by the lz4 CLI.
 */
public class LZ4FrameLinkedBlocksTest {

  private static final int FLG_VERSION = 0x40;
  private static final int FLG_BLOCK_INDEPENDENCE = 0x20;
  private static final int FLG_BLOCK_CHECKSUM = 0x10;
  private static final int FLG_CONTENT_SIZE = 0x08;
  private static final int FLG_CONTENT_CHECKSUM = 0x04;
  private static final int BD_64KB = 0x40;
  private static final int BD_256KB = 0x50;
  private static final int BD_4MB = 0x70;
  private static final int WINDOW = 65535; // largest match offset
  private static final XXHash32 XXH32 = XXHashFactory.safeInstance().hash32();

  static LZ4SafeDecompressor[] decompressors() {
    return Instances.SAFE_DECOMPRESSORS;
  }

  /** Growable byte array. */
  private static final class Bytes {
    byte[] buf = new byte[256];
    int size;

    void write(byte[] b) {
      ensure(b.length);
      System.arraycopy(b, 0, buf, size, b.length);
      size += b.length;
    }

    void write(int b) {
      ensure(1);
      buf[size++] = (byte) b;
    }

    void writeIntLE(int v) {
      for (int i = 0; i < 4; i++) {
        write(v >>> (8 * i));
      }
    }

    // Byte by byte, since a match may overlap its own output
    void copyMatch(int offset, int len) {
      ensure(len);
      for (int i = 0; i < len; i++, size++) {
        buf[size] = size >= offset ? buf[size - offset] : 0; // 0 for invalid frames, which must not decode
      }
    }

    private void ensure(int n) {
      if (size + n > buf.length) {
        buf = Arrays.copyOf(buf, Math.max(2 * buf.length, size + n));
      }
    }

    byte[] toByteArray() {
      return Arrays.copyOf(buf, size);
    }
  }

  /** Writes a frame block by block, and keeps the data it decodes to. */
  private static final class FrameWriter {
    final int flg;
    final int bd;
    final Bytes content = new Bytes();
    final List<byte[]> blocks = new ArrayList<>();
    final List<Boolean> compressed = new ArrayList<>();
    // the block being written by sequence() and lastLiterals()
    private Bytes block;

    FrameWriter(int flg, int bd) {
      this.flg = flg;
      this.bd = bd;
    }

    int maxBlockSize() {
      return 1 << (2 * ((bd >>> 4) & 7) + 8);
    }

    FrameWriter uncompressedBlock(byte[] data) {
      blocks.add(data);
      compressed.add(false);
      content.write(data);
      return this;
    }

    FrameWriter sequence(byte[] literals, int offset, int matchLen) {
      if (block == null) {
        block = new Bytes();
      }
      final int litLen = literals.length;
      final int ml = matchLen - LZ4Constants.MIN_MATCH;
      block.write((Math.min(litLen, 15) << 4) | Math.min(ml, 15));
      writeLength(litLen);
      block.write(literals);
      block.write(offset);
      block.write(offset >>> 8);
      writeLength(ml);
      content.write(literals);
      content.copyMatch(offset, matchLen);
      return this;
    }

    // Ends the compressed block. The last 5 bytes of a block are literals, and its last match starts at least 12 bytes
    // before its end: callers pass at least 12 literals after a match.
    FrameWriter lastLiterals(byte[] literals) {
      if (block == null) {
        block = new Bytes();
      }
      block.write(Math.min(literals.length, 15) << 4);
      writeLength(literals.length);
      block.write(literals);
      content.write(literals);
      blocks.add(block.toByteArray());
      compressed.add(true);
      block = null;
      return this;
    }

    private void writeLength(int len) {
      if (len >= 15) {
        len -= 15;
        for (; len >= 255; len -= 255) {
          block.write(255);
        }
        block.write(len);
      }
    }

    byte[] toByteArray() {
      final Bytes out = new Bytes();
      out.writeIntLE(LZ4FrameOutputStream.MAGIC);
      final int descriptorStart = out.size;
      out.write(flg);
      out.write(bd);
      if ((flg & FLG_CONTENT_SIZE) != 0) {
        out.writeIntLE(content.size);
        out.writeIntLE(0);
      }
      out.write((XXH32.hash(out.buf, descriptorStart, out.size - descriptorStart, 0) >> 8) & 0xFF);
      for (int i = 0; i < blocks.size(); i++) {
        final byte[] b = blocks.get(i);
        out.writeIntLE(b.length | (compressed.get(i) ? 0 : LZ4FrameOutputStream.LZ4_FRAME_INCOMPRESSIBLE_MASK));
        out.write(b);
        if ((flg & FLG_BLOCK_CHECKSUM) != 0) {
          out.writeIntLE(XXH32.hash(b, 0, b.length, 0));
        }
      }
      out.writeIntLE(0); // EndMark
      if ((flg & FLG_CONTENT_CHECKSUM) != 0) {
        out.writeIntLE(XXH32.hash(content.buf, 0, content.size, 0));
      }
      return out.toByteArray();
    }
  }

  private static byte[] randomBytes(Random rnd, int len) {
    final byte[] b = new byte[len];
    rnd.nextBytes(b);
    return b;
  }

  private static byte[] decode(byte[] frames, LZ4SafeDecompressor decompressor) throws IOException {
    try (InputStream is = new LZ4FrameInputStream(new ByteArrayInputStream(frames), decompressor, XXH32)) {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      final byte[] buf = new byte[8192];
      for (int n; (n = is.read(buf)) != -1; ) {
        out.write(buf, 0, n);
      }
      return out.toByteArray();
    }
  }

  // Decodes with a mix of read(), read(byte[], int, int) and skip() of various sizes, and checks the result
  private static void assertDecodes(byte[] expected, byte[] frames, LZ4SafeDecompressor decompressor, Random rnd)
      throws IOException {
    try (InputStream is = new LZ4FrameInputStream(new ByteArrayInputStream(frames), decompressor, XXH32)) {
      final byte[] buf = new byte[1 << 17];
      int pos = 0;
      while (true) {
        final int op = rnd.nextInt(8);
        final int len = 1 + rnd.nextInt(1 << rnd.nextInt(18));
        if (op == 0) {
          final int b = is.read();
          if (b == -1) {
            break;
          }
          assertEquals(expected[pos++], (byte) b, "at " + pos);
        } else if (op == 1) {
          final long n = is.skip(len);
          assertTrue(n >= 0 && n <= len);
          if (n == 0) { // end of stream
            break;
          }
          pos += (int) n;
        } else {
          final int n = is.read(buf, 0, len);
          if (n == -1) {
            break;
          }
          assertArrayEquals(Arrays.copyOfRange(expected, pos, pos + n), Arrays.copyOf(buf, n), "at " + pos);
          pos += n;
        }
      }
      assertEquals(expected.length, pos);
    }
  }

  @ParameterizedTest
  @MethodSource("decompressors")
  public void matchesReachBackAcrossBlocks(LZ4SafeDecompressor decompressor) throws IOException {
    final Random rnd = new Random(1);
    final FrameWriter w = new FrameWriter(FLG_VERSION | FLG_CONTENT_CHECKSUM, BD_64KB)
        .uncompressedBlock(randomBytes(rnd, 40000))
        .uncompressedBlock(randomBytes(rnd, 30000))
        // the farthest match, into the first block; a match across the boundary of the first two blocks
        .sequence(new byte[0], WINDOW, 100)
        .sequence(randomBytes(rnd, 3), 30000 + 100 + 3 + 50, 100)
        .lastLiterals(randomBytes(rnd, 20))
        // a match that starts in the previous block and continues into this one, overlapping its own output
        .sequence(new byte[0], 10, 1000)
        .lastLiterals(randomBytes(rnd, 12));
    final byte[] frame = w.toByteArray();
    assertArrayEquals(w.content.toByteArray(), decode(frame, decompressor));

    // the same blocks must not decode as independent blocks
    final FrameWriter independent = new FrameWriter(w.flg | FLG_BLOCK_INDEPENDENCE, w.bd);
    independent.blocks.addAll(w.blocks);
    independent.compressed.addAll(w.compressed);
    independent.content.write(w.content.toByteArray());
    assertThrows(IOException.class, () -> decode(independent.toByteArray(), decompressor));
  }

  @ParameterizedTest
  @MethodSource("decompressors")
  public void matchBeforeFrameStartIsRejected(LZ4SafeDecompressor decompressor) throws IOException {
    final Random rnd = new Random(2);
    final byte[] frame = new FrameWriter(FLG_VERSION, BD_64KB)
        .uncompressedBlock(randomBytes(rnd, 1000))
        .sequence(new byte[0], 1001, 4)
        .lastLiterals(randomBytes(rnd, 12))
        .toByteArray();
    assertThrows(IOException.class, () -> decode(frame, decompressor));

    // the history doesn't carry over to the next frame
    final byte[] first = new FrameWriter(FLG_VERSION, BD_64KB).uncompressedBlock(randomBytes(rnd, 1000)).toByteArray();
    final byte[] second = new FrameWriter(FLG_VERSION, BD_64KB)
        .sequence(randomBytes(rnd, 1), 2, 4)
        .lastLiterals(randomBytes(rnd, 12))
        .toByteArray();
    final byte[] frames = new byte[first.length + second.length];
    System.arraycopy(first, 0, frames, 0, first.length);
    System.arraycopy(second, 0, frames, first.length, second.length);
    assertThrows(IOException.class, () -> decode(frames, decompressor));
  }

  // Writes a frame of blockCount blocks of random sizes. Compressed blocks have random matches over the whole window
  private static FrameWriter randomFrame(Random rnd, int flg, int bd, int blockCount) {
    final FrameWriter w = new FrameWriter(flg, bd);
    addRandomBlocks(rnd, w, blockCount);
    return w;
  }

  private static void addRandomBlocks(Random rnd, FrameWriter w, int blockCount) {
    final boolean linked = (w.flg & FLG_BLOCK_INDEPENDENCE) == 0;
    for (int i = 0; i < blockCount; i++) {
      final int size;
      switch (rnd.nextInt(4)) {
        case 0:
          size = 1 + rnd.nextInt(100);
          break;
        case 1:
          size = 1 + rnd.nextInt(w.maxBlockSize());
          break;
        default:
          size = w.maxBlockSize() - rnd.nextInt(100);
      }
      if (rnd.nextInt(5) == 0) {
        w.uncompressedBlock(randomBytes(rnd, size));
        continue;
      }
      final int blockStart = w.content.size;
      final int historyStart = linked ? Math.max(0, blockStart - WINDOW) : blockStart;
      int remaining = size;
      // up to 19 literals and a match, followed by at least 12 last literals
      while (remaining >= 19 + LZ4Constants.MIN_MATCH + 12) {
        byte[] literals = randomBytes(rnd, rnd.nextInt(20));
        int available = Math.min(WINDOW, w.content.size + literals.length - historyStart);
        if (available == 0) { // nothing to reference yet
          literals = randomBytes(rnd, 1);
          available = 1;
        }
        final int maxMatchLen = remaining - 19 - 12;
        final int matchLen = LZ4Constants.MIN_MATCH
            + rnd.nextInt(Math.min(maxMatchLen - LZ4Constants.MIN_MATCH + 1, 1 << rnd.nextInt(16)));
        // either anywhere in the window, or near its start
        final int offset = rnd.nextBoolean() ? 1 + rnd.nextInt(available) : available - rnd.nextInt(Math.min(available, 64));
        w.sequence(literals, offset, matchLen);
        remaining -= literals.length + matchLen;
      }
      w.lastLiterals(randomBytes(rnd, remaining));
    }
  }

  @ParameterizedTest
  @MethodSource("decompressors")
  public void randomFrames(LZ4SafeDecompressor decompressor) throws IOException {
    final Random rnd = new Random(3);
    final int[] blockSizes = {BD_64KB, BD_256KB, BD_4MB};
    final int[] options = {0, FLG_BLOCK_CHECKSUM, FLG_CONTENT_SIZE | FLG_CONTENT_CHECKSUM};
    for (int iter = 0; iter < 20; iter++) {
      // concatenated frames, mostly linked, with different block sizes, so that buffers are reused across frames
      final Bytes frames = new Bytes();
      final Bytes expected = new Bytes();
      final int frameCount = 1 + rnd.nextInt(3);
      for (int f = 0; f < frameCount; f++) {
        // 4 MB blocks are slow to write here, so only some iterations use them
        final int bd = blockSizes[rnd.nextInt(iter % 5 == 0 ? 3 : 2)];
        final int flg = FLG_VERSION | options[rnd.nextInt(options.length)]
            | (rnd.nextInt(4) == 0 ? FLG_BLOCK_INDEPENDENCE : 0);
        final FrameWriter w = randomFrame(rnd, flg, bd, bd == BD_4MB ? 2 : 1 + rnd.nextInt(12));
        frames.write(w.toByteArray());
        expected.write(w.content.toByteArray());
      }
      assertDecodes(expected.toByteArray(), frames.toByteArray(), decompressor, rnd);
    }
  }

  /** What decoding a frame did with the buffer of LZ4FrameInputStream. */
  private static final class BufferStats {
    final ByteArrayOutputStream content = new ByteArrayOutputStream();
    // linked blocks not decoded right after the previous block: the history was moved before them
    int moves;
    int maxBufferLength;
  }

  // Decodes one block per read, and looks at where the stream decoded it in its buffer
  private static BufferStats decodeTracking(byte[] frame, LZ4SafeDecompressor decompressor) throws IOException {
    final BufferStats stats = new BufferStats();
    try (LZ4FrameInputStream is = new LZ4FrameInputStream(new ByteArrayInputStream(frame), decompressor, XXH32)) {
      final byte[] buf = new byte[1 << 22]; // a whole block of any size
      int previousEnd = -1;
      for (int n; (n = is.read(buf)) != -1; ) {
        final ByteBuffer buffer = is.decompressedBuffer();
        assertEquals(0, buffer.remaining(), "the block was not read at once");
        final int blockOff = buffer.limit() - n;
        if (previousEnd >= 0 && blockOff != previousEnd) {
          stats.moves++;
        }
        previousEnd = buffer.limit();
        stats.maxBufferLength = Math.max(stats.maxBufferLength, buffer.capacity());
        stats.content.write(buf, 0, n);
      }
    }
    return stats;
  }

  // Checks that the history was moved, but at most once per 64 KB decoded, and that the buffer stayed within
  // 2 * 64 KB + the maximum block size
  private static void assertHistoryMovesBounded(FrameWriter w, LZ4SafeDecompressor decompressor) throws IOException {
    final BufferStats stats = decodeTracking(w.toByteArray(), decompressor);
    assertArrayEquals(w.content.toByteArray(), stats.content.toByteArray());
    assertTrue(stats.moves > 0 && stats.moves <= w.content.size / (1 << 16), "moves: " + stats.moves);
    assertTrue(stats.maxBufferLength <= 2 * (1 << 16) + w.maxBlockSize(), "buffer: " + stats.maxBufferLength);
  }

  @ParameterizedTest
  @MethodSource("decompressors")
  public void historyIsMovedOncePer64KBWithStoredBlocks(LZ4SafeDecompressor decompressor) throws IOException {
    // The small compressed block makes the buffer just large enough for the history and a 1-byte block. Moving the
    // history whenever a block doesn't fit after it would then move it for each of the 1-byte blocks.
    final Random rnd = new Random(5);
    final FrameWriter w = new FrameWriter(FLG_VERSION | FLG_CONTENT_CHECKSUM, BD_64KB)
        .uncompressedBlock(randomBytes(rnd, 1))
        .lastLiterals(randomBytes(rnd, 262));
    for (int i = 0; i < 300_000; i++) {
      w.uncompressedBlock(randomBytes(rnd, 1));
    }
    assertHistoryMovesBounded(w, decompressor);
  }

  @ParameterizedTest
  @MethodSource("decompressors")
  public void historyIsMovedOncePer64KBWithCompressedBlocks(LZ4SafeDecompressor decompressor) throws IOException {
    // Compressed blocks of 258 bytes or more may decompress to the maximum block size, so the stream needs room for
    // 64 KB after the history for each of them. Each block starts with a match at the largest offset.
    final Random rnd = new Random(6);
    for (int blockSize : new int[] {316, 2000, 40000}) {
      final FrameWriter w = new FrameWriter(FLG_VERSION | FLG_CONTENT_CHECKSUM, BD_64KB)
          .uncompressedBlock(randomBytes(rnd, 1 << 16));
      for (int decoded = 0; decoded < (1 << 20); decoded += blockSize) {
        w.sequence(new byte[0], WINDOW, 4).lastLiterals(randomBytes(rnd, blockSize - 4));
      }
      assertHistoryMovesBounded(w, decompressor);
    }
  }

  @ParameterizedTest
  @MethodSource("decompressors")
  public void linkedBufferIsBounded(LZ4SafeDecompressor decompressor) throws IOException {
    final Random rnd = new Random(7);
    final FrameWriter w = new FrameWriter(FLG_VERSION, BD_4MB).uncompressedBlock(randomBytes(rnd, 1 << 16));
    for (int i = 0; i < 300; i++) {
      w.sequence(new byte[0], WINDOW, 4).lastLiterals(randomBytes(rnd, 20000));
    }
    final BufferStats stats = decodeTracking(w.toByteArray(), decompressor);
    assertArrayEquals(w.content.toByteArray(), stats.content.toByteArray());
    assertTrue(stats.moves > 0, "moves: " + stats.moves);
    assertTrue(stats.maxBufferLength <= 2 * (1 << 16) + w.maxBlockSize(), "buffer: " + stats.maxBufferLength);
  }

  @ParameterizedTest
  @MethodSource("decompressors")
  public void emptyUncompressedBlocksDontEndTheFrame(LZ4SafeDecompressor decompressor) throws IOException {
    // A block header of 0x80000000 is an empty uncompressed block, such as a keep-alive. Only 0 is an EndMark.
    final Random rnd = new Random(8);
    for (int flg : new int[] {FLG_VERSION, FLG_VERSION | FLG_BLOCK_INDEPENDENCE}) {
      for (int options : new int[] {0, FLG_BLOCK_CHECKSUM | FLG_CONTENT_CHECKSUM}) {
        final FrameWriter w = new FrameWriter(flg | options, BD_64KB)
            .uncompressedBlock(new byte[0])
            .uncompressedBlock(randomBytes(rnd, 100))
            .uncompressedBlock(new byte[0])
            .uncompressedBlock(new byte[0]);
        if ((flg & FLG_BLOCK_INDEPENDENCE) == 0) {
          // the history continues across empty blocks
          w.sequence(new byte[0], 100, 50).lastLiterals(randomBytes(rnd, 12));
        } else {
          w.sequence(randomBytes(rnd, 10), 10, 50).lastLiterals(randomBytes(rnd, 12));
        }
        w.uncompressedBlock(new byte[0]);
        assertArrayEquals(w.content.toByteArray(), decode(w.toByteArray(), decompressor),
            "FLG " + Integer.toHexString(flg | options));
      }
    }
  }

  @Test
  public void flgRoundTrips() {
    int accepted = 0;
    for (int b = 0; b < 256; b++) {
      final LZ4FrameOutputStream.FLG flg;
      try {
        flg = LZ4FrameOutputStream.FLG.fromByte((byte) b);
      } catch (RuntimeException e) {
        if ((b & 3) == 0) { // only the version is wrong
          assertEquals("Version " + (b >>> 6) + " is unsupported", e.getMessage());
        }
        continue;
      }
      accepted++;
      assertEquals((byte) b, flg.toByte(), "FLG " + Integer.toHexString(b));
    }
    // version 01, no dictionary ID, reserved bit unset: the other 4 bits are free, including B.Indep
    assertEquals(16, accepted);
  }

  @Test
  public void subclassesWithoutPrefixSupportRejectAPrefix() throws IOException {
    final LZ4SafeDecompressor safe = LZ4Factory.safeInstance().safeDecompressor();
    // does not override decompressWithPrefix, like subclasses written before it was public
    final LZ4SafeDecompressor custom = new LZ4SafeDecompressor() {
      @Override
      public int decompress(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen) {
        return safe.decompress(src, srcOff, srcLen, dest, destOff, maxDestLen);
      }

      @Override
      public int decompress(ByteBuffer src, int srcOff, int srcLen, ByteBuffer dest, int destOff, int maxDestLen) {
        return safe.decompress(src, srcOff, srcLen, dest, destOff, maxDestLen);
      }
    };
    final Random rnd = new Random(4);
    // the first block of a frame has no prefix
    final FrameWriter first = new FrameWriter(FLG_VERSION, BD_64KB)
        .sequence(randomBytes(rnd, 10), 10, 100)
        .lastLiterals(randomBytes(rnd, 12));
    assertArrayEquals(first.content.toByteArray(), decode(first.toByteArray(), custom));

    final byte[] frame = new FrameWriter(FLG_VERSION, BD_64KB)
        .uncompressedBlock(randomBytes(rnd, 1000))
        .sequence(new byte[0], 1000, 4)
        .lastLiterals(randomBytes(rnd, 12))
        .toByteArray();
    final IOException e = assertThrows(IOException.class, () -> decode(frame, custom));
    assertTrue(e.getCause().getMessage().contains("does not support linked blocks"), e.getCause().getMessage());

    // the public methods: a prefix of 0 delegates to decompress, others fail
    final byte[] block = first.blocks.get(0);
    final int n = first.content.size;
    final byte[] dest = new byte[n + 10];
    assertEquals(n, custom.decompressWithPrefix(block, 0, block.length, dest, 10, n, 0));
    assertArrayEquals(first.content.toByteArray(), Arrays.copyOfRange(dest, 10, 10 + n));
    final ByteBuffer destBuf = ByteBuffer.allocateDirect(n + 10);
    assertEquals(n, custom.decompressWithPrefix(ByteBuffer.wrap(block), 0, block.length, destBuf, 10, n, 0));
    final byte[] out = new byte[n];
    ((ByteBuffer) destBuf.position(10)).get(out);
    assertArrayEquals(first.content.toByteArray(), out);
    assertThrows(LZ4Exception.class, () -> custom.decompressWithPrefix(block, 0, block.length, dest, 10, n, 1));
    assertThrows(LZ4Exception.class,
        () -> custom.decompressWithPrefix(ByteBuffer.wrap(block), 0, block.length, ByteBuffer.allocate(n + 10), 10, n, 1));
    // the arguments are checked first, as in the other implementations
    assertThrows(IllegalArgumentException.class, () -> custom.decompressWithPrefix(block, 0, block.length, dest, 10, n, -1));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> custom.decompressWithPrefix(block, 0, block.length, dest, 10, n, 11));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> custom.decompressWithPrefix(ByteBuffer.wrap(block), 0, block.length, ByteBuffer.allocate(n + 10), 10, n, 11));
  }

  // A block whose first match has the given offset
  private static byte[] blockWithMatch(int offset) {
    final FrameWriter w = new FrameWriter(FLG_VERSION, BD_64KB)
        .sequence(new byte[0], offset, 20)
        .lastLiterals(new byte[12]);
    return w.blocks.get(0);
  }

  @ParameterizedTest
  @MethodSource("decompressors")
  public void decompressWithPrefixBounds(LZ4SafeDecompressor decompressor) {
    final int destOff = 100;
    final byte[] dest = new byte[destOff + 64];
    for (int i = 0; i < destOff; i++) {
      dest[i] = (byte) i;
    }
    final byte[] block = blockWithMatch(30);
    assertEquals(32, decompressor.decompressWithPrefix(block, 0, block.length, dest, destOff, 64, 30));
    for (int i = 0; i < 20; i++) {
      assertEquals((byte) (destOff - 30 + i % 30), dest[destOff + i]);
    }

    // the match starts one byte before the prefix
    assertThrows(LZ4Exception.class, () -> decompressor.decompressWithPrefix(block, 0, block.length, dest, destOff, 64, 29));
    assertThrows(LZ4Exception.class, () -> decompressor.decompressWithPrefix(block, 0, block.length, dest, destOff, 64, 0));
    assertThrows(LZ4Exception.class, () -> decompressor.decompress(block, 0, block.length, dest, destOff, 64));
    assertThrows(IllegalArgumentException.class,
        () -> decompressor.decompressWithPrefix(block, 0, block.length, dest, destOff, 64, -1));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> decompressor.decompressWithPrefix(block, 0, block.length, dest, destOff, 64, destOff + 1));

    // a prefix of 64 KB or more
    final byte[] large = new byte[2 * WINDOW + 64];
    final byte[] farthest = blockWithMatch(WINDOW);
    assertEquals(32, decompressor.decompressWithPrefix(farthest, 0, farthest.length, large, 2 * WINDOW, 64, 2 * WINDOW));
  }

  /** How the public prefix API is called: with arrays, or with ByteBuffers of a kind. */
  enum BufferKind {
    ARRAY,
    HEAP,
    // a heap buffer with a non-zero arrayOffset, little-endian
    HEAP_SLICE,
    DIRECT,
    DIRECT_LITTLE_ENDIAN,
    // a read-only heap source, which has no accessible array, and a direct destination
    READ_ONLY_SRC
  }

  private static ByteBuffer copyToBuffer(byte[] b, boolean direct, ByteOrder order) {
    final ByteBuffer buf = direct ? ByteBuffer.allocateDirect(b.length) : ByteBuffer.allocate(b.length);
    buf.put(b).clear();
    return buf.order(order);
  }

  /**
   * Calls decompressWithPrefix with the given kind of buffers. dest holds the prefix and receives the output, also
   * for ByteBuffers. Checks that the positions and limits of ByteBuffers are unchanged.
   */
  private static int decompressWithPrefix(LZ4SafeDecompressor decompressor, BufferKind kind, byte[] src, int srcOff,
      int srcLen, byte[] dest, int destOff, int maxDestLen, int prefixLen) {
    final ByteBuffer srcBuf, destBuf;
    switch (kind) {
      case ARRAY:
        return decompressor.decompressWithPrefix(src, srcOff, srcLen, dest, destOff, maxDestLen, prefixLen);
      case HEAP:
        srcBuf = ByteBuffer.wrap(src);
        destBuf = ByteBuffer.wrap(dest);
        break;
      case HEAP_SLICE: {
        final ByteBuffer s = ByteBuffer.allocate(src.length + 3);
        s.position(3);
        srcBuf = s.slice();
        srcBuf.put(src).clear();
        final ByteBuffer d = ByteBuffer.allocate(dest.length + 5);
        d.position(5);
        destBuf = d.slice().order(ByteOrder.LITTLE_ENDIAN);
        destBuf.put(dest).clear();
        assertEquals(5, destBuf.arrayOffset());
        break;
      }
      case DIRECT:
        srcBuf = copyToBuffer(src, true, ByteOrder.BIG_ENDIAN);
        destBuf = copyToBuffer(dest, true, ByteOrder.BIG_ENDIAN);
        break;
      case DIRECT_LITTLE_ENDIAN:
        srcBuf = copyToBuffer(src, true, ByteOrder.LITTLE_ENDIAN);
        destBuf = copyToBuffer(dest, true, ByteOrder.LITTLE_ENDIAN);
        break;
      case READ_ONLY_SRC:
        srcBuf = ByteBuffer.wrap(src).asReadOnlyBuffer();
        destBuf = copyToBuffer(dest, true, ByteOrder.BIG_ENDIAN);
        break;
      default:
        throw new AssertionError(kind);
    }
    // offsets are absolute: the positions don't matter. (The Java implementations access the buffers up to their
    // limits only, as for decompress, so the limits stay at the capacity.)
    srcBuf.position(srcBuf.capacity() / 3);
    destBuf.position(destBuf.capacity() / 3);
    final int n;
    try {
      n = decompressor.decompressWithPrefix(srcBuf, srcOff, srcLen, destBuf, destOff, maxDestLen, prefixLen);
    } catch (RuntimeException e) {
      try {
        afterDecompressWithPrefix(srcBuf, destBuf, dest);
      } catch (AssertionError a) {
        a.addSuppressed(e);
        throw a;
      }
      throw e;
    }
    afterDecompressWithPrefix(srcBuf, destBuf, dest);
    return n;
  }

  // Checks that the positions and limits are unchanged, and copies the destination buffer to dest
  private static void afterDecompressWithPrefix(ByteBuffer srcBuf, ByteBuffer destBuf, byte[] dest) {
    final ByteBuffer d = destBuf.duplicate();
    d.clear();
    d.get(dest);
    assertEquals(srcBuf.capacity() / 3, srcBuf.position());
    assertEquals(srcBuf.capacity(), srcBuf.limit());
    assertEquals(destBuf.capacity() / 3, destBuf.position());
    assertEquals(destBuf.capacity(), destBuf.limit());
  }

  /**
   * Decodes a single frame block by block with the public prefix API, the way a decoder that keeps its own history
   * would: each compressed block is decoded into a new buffer, after a copy of the last maxPrefix bytes of the data
   * decoded before it in the frame, and after some garbage that must not be read.
   */
  private static byte[] decodeWithPrefixApi(byte[] frame, LZ4SafeDecompressor decompressor, BufferKind kind,
      int maxPrefix) {
    final ByteBuffer in = ByteBuffer.wrap(frame).order(ByteOrder.LITTLE_ENDIAN);
    assertEquals(LZ4FrameOutputStream.MAGIC, in.getInt());
    final int flg = in.get() & 0xFF;
    final int bd = in.get() & 0xFF;
    if ((flg & FLG_CONTENT_SIZE) != 0) {
      in.getLong();
    }
    in.get(); // header checksum
    final boolean linked = (flg & FLG_BLOCK_INDEPENDENCE) == 0;
    final int maxBlockSize = 1 << (2 * ((bd >>> 4) & 7) + 8);
    final Bytes out = new Bytes();
    final int garbage = 7;
    for (int header; (header = in.getInt()) != 0; ) {
      final byte[] block = new byte[header & ~LZ4FrameOutputStream.LZ4_FRAME_INCOMPRESSIBLE_MASK];
      in.get(block);
      if ((flg & FLG_BLOCK_CHECKSUM) != 0) {
        in.getInt();
      }
      if ((header & LZ4FrameOutputStream.LZ4_FRAME_INCOMPRESSIBLE_MASK) != 0) {
        out.write(block);
        continue;
      }
      final int prefixLen = linked ? Math.min(out.size, maxPrefix) : 0;
      final int destOff = garbage + prefixLen;
      final byte[] dest = new byte[destOff + maxBlockSize + garbage];
      Arrays.fill(dest, (byte) 0x5A);
      System.arraycopy(out.buf, out.size - prefixLen, dest, garbage, prefixLen);
      final int n = decompressWithPrefix(decompressor, kind, block, 0, block.length, dest, destOff, maxBlockSize,
          prefixLen);
      out.write(Arrays.copyOfRange(dest, destOff, destOff + n));
    }
    if ((flg & FLG_CONTENT_CHECKSUM) != 0) {
      in.getInt();
    }
    assertFalse(in.hasRemaining());
    return out.toByteArray();
  }

  static Stream<Arguments> decompressorsAndKinds() {
    final List<Arguments> args = new ArrayList<>();
    for (LZ4SafeDecompressor decompressor : decompressors()) {
      for (BufferKind kind : BufferKind.values()) {
        args.add(Arguments.of(decompressor, kind));
      }
    }
    return args.stream();
  }

  @ParameterizedTest
  @MethodSource("decompressorsAndKinds")
  public void prefixApiRoundTrips(LZ4SafeDecompressor decompressor, BufferKind kind) throws IOException {
    final Random rnd = new Random(6);
    final int[] options = {0, FLG_BLOCK_CHECKSUM, FLG_CONTENT_SIZE | FLG_CONTENT_CHECKSUM};
    for (int iter = 0; iter < 8; iter++) {
      final int flg = FLG_VERSION | options[rnd.nextInt(options.length)];
      final FrameWriter w = randomFrame(rnd, flg, rnd.nextBoolean() ? BD_64KB : BD_256KB, 1 + rnd.nextInt(8));
      final byte[] frame = w.toByteArray();
      final byte[] expected = w.content.toByteArray();
      // the same as LZ4FrameInputStream, with a prefix of the window, of 64 KB, and of more
      assertArrayEquals(expected, decode(frame, decompressor));
      assertArrayEquals(expected, decodeWithPrefixApi(frame, decompressor, kind, WINDOW));
      assertArrayEquals(expected, decodeWithPrefixApi(frame, decompressor, kind, WINDOW + 1));
      assertArrayEquals(expected, decodeWithPrefixApi(frame, decompressor, kind, Integer.MAX_VALUE));
    }
  }

  @ParameterizedTest
  @MethodSource("decompressorsAndKinds")
  public void prefixLengths(LZ4SafeDecompressor decompressor, BufferKind kind) {
    final Random rnd = new Random(7);
    // a block of literals only: any prefix, including none, gives the same as decompress
    final FrameWriter literalsOnly = new FrameWriter(FLG_VERSION, BD_64KB).lastLiterals(randomBytes(rnd, 100));
    final byte[] literalsBlock = literalsOnly.blocks.get(0);
    for (int prefixLen : new int[] {0, 1, WINDOW, WINDOW + 1, 3 * WINDOW}) {
      final byte[] dest = new byte[prefixLen + 100];
      assertEquals(100, decompressWithPrefix(decompressor, kind, literalsBlock, 0, literalsBlock.length, dest,
          prefixLen, 100, prefixLen));
      assertArrayEquals(literalsOnly.content.toByteArray(), Arrays.copyOfRange(dest, prefixLen, prefixLen + 100));
    }

    for (int offset : new int[] {1, 30, WINDOW}) {
      final byte[] block = blockWithMatch(offset);
      // prefixes of exactly the match offset, of 64 KB and of more than 64 KB; the match can't reach further
      for (int prefixLen : new int[] {offset, WINDOW + 1, 3 * WINDOW}) {
        final int garbage = 3;
        final int destOff = garbage + prefixLen;
        final byte[] dest = new byte[destOff + 64];
        final byte[] prefix = randomBytes(rnd, prefixLen);
        System.arraycopy(prefix, 0, dest, garbage, prefixLen);
        assertEquals(32, decompressWithPrefix(decompressor, kind, block, 0, block.length, dest, destOff, 64,
            prefixLen));
        for (int i = 0; i < 20; i++) {
          assertEquals(prefix[prefixLen - offset + i % offset], dest[destOff + i], "offset " + offset + " at " + i);
        }
        // the prefix is not written to
        assertArrayEquals(prefix, Arrays.copyOfRange(dest, garbage, destOff));
      }
      // the match starts one byte before the prefix
      final byte[] dest = new byte[offset + 64];
      assertThrows(LZ4Exception.class,
          () -> decompressWithPrefix(decompressor, kind, block, 0, block.length, dest, offset, 64, offset - 1));
    }
  }

  @ParameterizedTest
  @MethodSource("decompressorsAndKinds")
  public void prefixApiRejectsOutOfRangeArguments(LZ4SafeDecompressor decompressor, BufferKind kind) {
    final byte[] block = blockWithMatch(30);
    final int destOff = 40;
    final byte[] dest = new byte[destOff + 64];
    final byte[] before = dest.clone();
    final int len = block.length;
    // valid arguments
    assertEquals(32, decompressWithPrefix(decompressor, kind, block, 0, len, dest.clone(), destOff, 64, 30));

    assertThrows(IllegalArgumentException.class,
        () -> decompressWithPrefix(decompressor, kind, block, 0, len, dest, destOff, 64, -1));
    assertThrows(IllegalArgumentException.class,
        () -> decompressWithPrefix(decompressor, kind, block, 0, len, dest, destOff, -1, 30));
    assertThrows(IllegalArgumentException.class,
        () -> decompressWithPrefix(decompressor, kind, block, 0, -1, dest, destOff, 64, 30));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> decompressWithPrefix(decompressor, kind, block, 0, len, dest, destOff, 64, destOff + 1));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> decompressWithPrefix(decompressor, kind, block, 0, len, dest, destOff, 64, Integer.MAX_VALUE));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> decompressWithPrefix(decompressor, kind, block, 0, len, dest, destOff, 65, 30));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> decompressWithPrefix(decompressor, kind, block, 0, len, dest, -1, 64, 0));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> decompressWithPrefix(decompressor, kind, block, 0, len, dest, dest.length + 1, 0, 0));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> decompressWithPrefix(decompressor, kind, block, 0, len, dest, destOff, Integer.MAX_VALUE, 30));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> decompressWithPrefix(decompressor, kind, block, 1, len, dest, destOff, 64, 30));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> decompressWithPrefix(decompressor, kind, block, -1, len, dest, destOff, 64, 30));
    assertThrows(ArrayIndexOutOfBoundsException.class,
        () -> decompressWithPrefix(decompressor, kind, block, Integer.MAX_VALUE, 1, dest, destOff, 64, 30));
    // nothing was written
    assertArrayEquals(before, dest);
  }

  @ParameterizedTest
  @MethodSource("decompressors")
  public void prefixApiRejectsReadOnlyDestination(LZ4SafeDecompressor decompressor) {
    final byte[] block = blockWithMatch(30);
    final byte[] empty = {0};
    for (ByteBuffer dest : new ByteBuffer[] {ByteBuffer.allocate(100), ByteBuffer.allocateDirect(100)}) {
      assertThrows(ReadOnlyBufferException.class, () -> decompressor.decompressWithPrefix(ByteBuffer.wrap(block), 0,
          block.length, dest.asReadOnlyBuffer(), 30, 64, 30));
      // also when nothing would be written
      assertThrows(ReadOnlyBufferException.class, () -> decompressor.decompressWithPrefix(ByteBuffer.wrap(empty), 0,
          1, dest.asReadOnlyBuffer(), 30, 0, 30));
    }
  }

  @Test
  public void nativeDecompressesReadOnlySourcesWithLiblz4() {
    // 14 literals, then a match of 4 at offset 8 and an empty last sequence: the end doesn't follow the format, but
    // liblz4 accepts it when the output has room. The result must not depend on the kind of source buffer.
    final byte[] block = new byte[18];
    block[0] = (byte) 0xE0;
    for (int i = 0; i < 14; i++) {
      block[1 + i] = (byte) ('a' + i);
    }
    block[15] = 8;
    final LZ4SafeDecompressor decompressor = LZ4Factory.nativeInstance().safeDecompressor();
    final int expected = decompressor.decompress(block, 0, block.length, new byte[64], 0, 64);
    final ByteBuffer readOnly = ByteBuffer.wrap(block).asReadOnlyBuffer();
    assertEquals(expected, decompressor.decompress(readOnly, 0, block.length, ByteBuffer.allocate(64), 0, 64));
    assertEquals(expected,
        decompressor.decompressWithPrefix(readOnly, 0, block.length, ByteBuffer.allocateDirect(64), 0, 64, 0));
    assertEquals(expected,
        decompressor.decompressWithPrefix(readOnly, 0, block.length, ByteBuffer.allocate(74), 10, 64, 10));
  }

  @Test
  public void nativePrefixFallsBackToJavaWithoutNativeSupport() {
    // as with an older native library on java.library.path, which lacks LZ4_decompress_safe_usingDict
    final LZ4SafeDecompressor decompressor = LZ4Factory.nativeInstance().safeDecompressor();
    assertTrue(decompressor instanceof LZ4JNISafeDecompressor);
    LZ4JNISafeDecompressor.NO_NATIVE_PREFIX = true;
    try {
      final byte[] block = blockWithMatch(30);
      for (BufferKind kind : BufferKind.values()) {
        final byte[] dest = new byte[100];
        for (int i = 0; i < 40; i++) {
          dest[i] = (byte) i;
        }
        assertEquals(32, decompressWithPrefix(decompressor, kind, block, 0, block.length, dest, 40, 60, 30), kind.name());
        for (int i = 0; i < 20; i++) {
          assertEquals((byte) (10 + i % 30), dest[40 + i]);
        }
        assertThrows(LZ4Exception.class,
            () -> decompressWithPrefix(decompressor, kind, block, 0, block.length, dest, 40, 60, 29));
      }
    } finally {
      LZ4JNISafeDecompressor.NO_NATIVE_PREFIX = false;
    }
  }

  // The outcome of a call: the returned length and output, or null if the input was rejected
  private static String outcome(LZ4SafeDecompressor decompressor, BufferKind kind, byte[] src, byte[] dest,
      int destOff, int maxDestLen, int prefixLen) {
    try {
      final int n = decompressWithPrefix(decompressor, kind, src, 0, src.length, dest, destOff, maxDestLen, prefixLen);
      return n + " " + Arrays.toString(Arrays.copyOfRange(dest, destOff, destOff + n));
    } catch (LZ4Exception e) {
      return null;
    }
  }

  @Test
  public void prefixApiImplementationsAgree() {
    final Random rnd = new Random(8);
    final LZ4SafeDecompressor nativeDecompressor = LZ4Factory.nativeInstance().safeDecompressor();
    final LZ4SafeDecompressor[] javaDecompressors = {
        LZ4Factory.safeInstance().safeDecompressor(), LZ4Factory.unsafeInsecureInstance().safeDecompressor()};
    for (int iter = 0; iter < 300; iter++) {
      // valid blocks that reference the previous blocks, and corrupted ones
      final FrameWriter w = randomFrame(rnd, FLG_VERSION, BD_64KB, 1 + rnd.nextInt(3));
      final int historyLen = w.content.size;
      addRandomBlocks(rnd, w, 1); // stored blocks are passed as compressed ones too, mostly invalid
      final byte[] block = w.blocks.get(w.blocks.size() - 1).clone();
      final boolean valid = w.compressed.get(w.compressed.size() - 1) && rnd.nextBoolean();
      if (!valid) {
        for (int i = rnd.nextInt(4); i >= 0; i--) {
          block[rnd.nextInt(block.length)] = (byte) rnd.nextInt();
        }
      }
      final int prefixLen = rnd.nextInt(4) == 0 ? rnd.nextInt(historyLen + 1) : Math.min(historyLen, WINDOW + rnd.nextInt(2));
      final int garbage = rnd.nextInt(10);
      final int destOff = garbage + prefixLen;
      final int maxDestLen = rnd.nextInt(4) == 0 ? rnd.nextInt(1 << 16) : 1 << 16;
      final byte[] template = new byte[destOff + maxDestLen + rnd.nextInt(10)];
      rnd.nextBytes(template);
      System.arraycopy(w.content.buf, historyLen - prefixLen, template, garbage, prefixLen);
      final String message = "iteration " + iter;

      // the Java implementations agree on everything
      final String expected = outcome(javaDecompressors[0], BufferKind.ARRAY, block, template.clone(), destOff,
          maxDestLen, prefixLen);
      for (LZ4SafeDecompressor decompressor : javaDecompressors) {
        for (BufferKind kind : BufferKind.values()) {
          assertEquals(expected, outcome(decompressor, kind, block, template.clone(), destOff, maxDestLen, prefixLen),
              message + ", " + decompressor + " " + kind);
        }
      }
      // liblz4 accepts some blocks whose end doesn't follow the format, which the Java implementations reject. It must
      // agree on the others, and with itself for all kinds of buffers.
      final String expectedNative = outcome(nativeDecompressor, BufferKind.ARRAY, block, template.clone(), destOff,
          maxDestLen, prefixLen);
      if (expected != null || valid) {
        assertEquals(expected, expectedNative, message + ", native");
      }
      for (BufferKind kind : BufferKind.values()) {
        assertEquals(expectedNative,
            outcome(nativeDecompressor, kind, block, template.clone(), destOff, maxDestLen, prefixLen),
            message + ", native " + kind);
      }
      if (valid && prefixLen == Math.min(historyLen, WINDOW + 1) && maxDestLen == 1 << 16) {
        assertEquals(w.content.size - historyLen + " "
            + Arrays.toString(Arrays.copyOfRange(w.content.buf, historyLen, w.content.size)), expected, message);
      }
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

  // Compressible data, whose repetitions are less than 64 KB apart, with incompressible parts in between
  private static byte[] cliTestData() throws IOException {
    final byte[] text;
    try (InputStream is = LZ4FrameLinkedBlocksTest.class.getResourceAsStream("/calgary/book1")) {
      text = new byte[40000];
      int n = 0;
      for (int r; n < text.length && (r = is.read(text, n, text.length - n)) != -1; ) {
        n += r;
      }
      assertEquals(text.length, n);
    }
    final Random rnd = new Random(5);
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    while (out.size() < 6 << 20) {
      if (rnd.nextInt(10) == 0) {
        out.write(randomBytes(rnd, 200000), 0, 200000);
      } else {
        final int start = rnd.nextInt(text.length / 2);
        final byte[] chunk = Arrays.copyOfRange(text, start, start + 1000 + rnd.nextInt(text.length / 2 - 1000));
        chunk[rnd.nextInt(chunk.length)] ^= 1;
        out.write(chunk, 0, chunk.length);
      }
    }
    return out.toByteArray();
  }

  @Test
  public void decodesLz4CliLinkedFrames() throws IOException, InterruptedException {
    final boolean cli = hasLz4Cli();
    // CI must run this test, like LZ4FrameIOStreamTest
    assertFalse(!cli && "true".equals(System.getenv("CI")), "lz4 CLI not available");
    Assumptions.assumeTrue(cli);
    final byte[] data = cliTestData();
    final File in = Files.createTempFile("lz4linked", ".dat").toFile();
    final File out = Files.createTempFile("lz4linked", ".lz4").toFile();
    try {
      Files.write(in.toPath(), data);
      final String[][] optionSets = {
          {"-B4"}, {"-B5"}, {"-B6"}, {"-B7"}, {"-B4", "-BX"}, {"-B5", "--content-size", "--no-frame-crc"}, {"-B4", "-9"}};
      for (String[] options : optionSets) {
        final List<String> cmd = new ArrayList<>(Arrays.asList("lz4", "-q", "-f", "-BD"));
        cmd.addAll(Arrays.asList(options));
        cmd.add(in.getAbsolutePath());
        cmd.add(out.getAbsolutePath());
        assertEquals(0, new ProcessBuilder(cmd).inheritIO().start().waitFor(), cmd.toString());
        final byte[] frame = Files.readAllBytes(out.toPath());
        assertEquals(0, frame[4] & FLG_BLOCK_INDEPENDENCE, "linked blocks expected");
        for (LZ4SafeDecompressor decompressor : decompressors()) {
          assertArrayEquals(data, decode(frame, decompressor), cmd + " " + decompressor);
          for (BufferKind kind : BufferKind.values()) {
            assertArrayEquals(data, decodeWithPrefixApi(frame, decompressor, kind, WINDOW + 1),
                cmd + " " + decompressor + " " + kind);
          }
        }
        // a prefix longer than the window
        assertArrayEquals(data, decodeWithPrefixApi(frame, decompressors()[0], BufferKind.DIRECT, 3 * WINDOW), cmd.toString());

        // the frame depends on the history: it doesn't decode as independent blocks
        final int descriptorEnd = (frame[4] & FLG_CONTENT_SIZE) != 0 ? 14 : 6;
        frame[4] |= FLG_BLOCK_INDEPENDENCE;
        frame[descriptorEnd] = (byte) ((XXH32.hash(frame, 4, descriptorEnd - 4, 0) >> 8) & 0xFF);
        try {
          assertFalse(Arrays.equals(data, decode(frame, LZ4Factory.safeInstance().safeDecompressor())), cmd.toString());
        } catch (IOException expected) {
          // matches before the block start
        }
      }
    } finally {
      in.delete();
      out.delete();
    }
  }
}
