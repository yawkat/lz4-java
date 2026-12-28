package net.jpountz.lz4;

/*
 * Copyright 2025 Jonas Konrad and the lz4-java contributors.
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static net.jpountz.lz4.LZ4Constants.MIN_MATCH;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class OutOfBoundsTest {
  private static Stream<LZ4Factory> lz4Factories() {
    return Stream.of(
      LZ4Factory.fastestInstance(),
      LZ4Factory.fastestJavaInstance(),
      // LZ4Factory.nativeInsecureInstance(),
      LZ4Factory.nativeInstance(),
      LZ4Factory.safeInstance(),
      LZ4Factory.unsafeInsecureInstance()
    );
  }

  static Stream<LZ4FastDecompressor> fastDecompressors() {
    return lz4Factories().map(LZ4Factory::fastDecompressor);
  }

  private static Stream<LZ4SafeDecompressor> safeDecompressors() {
    return lz4Factories().map(LZ4Factory::safeDecompressor);
  }

  static Stream<LZ4DecompressorWithLength> decompressorsWithLength() {
    LZ4Factory factory = LZ4Factory.safeInstance();
    return Stream.of(
      new LZ4DecompressorWithLength(factory.fastDecompressor()),
      new LZ4DecompressorWithLength(factory.safeDecompressor())
    );
  }

  static Stream<LZ4DecompressorWithLength> limitedDecompressorsWithLength() {
    LZ4Factory factory = LZ4Factory.safeInstance();
    return Stream.of(
      new LZ4DecompressorWithLength(factory.fastDecompressor(), 15),
      new LZ4DecompressorWithLength(factory.safeDecompressor(), 15)
    );
  }

  /**
   * Abstraction over {@link LZ4FastDecompressor} and {@link LZ4SafeDecompressor}.
   *
   * <p>Should only be used for decompression which is expected to fail, because for the non-failing case
   * {@link LZ4FastDecompressor} and {@link LZ4SafeDecompressor} behave differently regarding whether the
   * input or output should be fully consumed.
   */
  public interface FallibleDecompressor {
    void decompress(byte[] input, byte[] output) throws LZ4Exception;

    static FallibleDecompressor fromFast(LZ4FastDecompressor fastDecompressor) {
      return new FallibleDecompressor() {
        @Override
        public void decompress(byte[] src, byte[] dest) throws LZ4Exception {
          fastDecompressor.decompress(src, dest);
        }

        @Override
        public String toString() {
          return fastDecompressor.toString();
        }
      };
    }

    static FallibleDecompressor fromSafe(LZ4SafeDecompressor safeDecompressor) {
      return new FallibleDecompressor() {
        @Override
        public void decompress(byte[] src, byte[] dest) throws LZ4Exception {
          safeDecompressor.decompress(src, dest);
        }

        @Override
        public String toString() {
          return safeDecompressor.toString();
        }
      };
    }
  }

  static Stream<FallibleDecompressor> allDecompressors() {
    return Stream.concat(fastDecompressors().map(FallibleDecompressor::fromFast),
      safeDecompressors().map(FallibleDecompressor::fromSafe));
  }

  @ParameterizedTest
  @MethodSource("allDecompressors")
  public void incompleteInput(FallibleDecompressor decompressor) {
    byte[] input = {
      (byte) 0xf0,
      -1, -1, -1, -1, -1, -1, -1, -1, 0
    };
    byte[] output = new byte[2055];
    assertThrows(LZ4Exception.class, () -> decompressor.decompress(input, output));
  }

  @ParameterizedTest
  @MethodSource("decompressorsWithLength")
  public void impossibleDeclaredLength(LZ4DecompressorWithLength decompressor) {
    byte[] input = {
      0, 0, 0x10, 0, // 1 MiB decompressed length
      0 // empty LZ4 block
    };
    LZ4Exception exception = assertThrows(LZ4Exception.class, () -> decompressor.decompress(input));
    assertEquals("Decompressed length 1048576 exceeds maximum compression ratio of 255 for compressed length 1",
      exception.getMessage());

    Arrays.fill(input, 0, 4, (byte) 0xff); // negative decompressed length
    exception = assertThrows(LZ4Exception.class, () -> decompressor.decompress(input));
    assertEquals("Invalid decompressed length: -1", exception.getMessage());

    int declaredLength = 64 * 1024 * 1024 + 1;
    byte[] defaultLimitInput = new byte[4 + (declaredLength + 254) / 255];
    defaultLimitInput[0] = (byte) declaredLength;
    defaultLimitInput[1] = (byte) (declaredLength >>> 8);
    defaultLimitInput[2] = (byte) (declaredLength >>> 16);
    defaultLimitInput[3] = (byte) (declaredLength >>> 24);
    exception = assertThrows(LZ4Exception.class, () -> decompressor.decompress(defaultLimitInput));
    assertEquals("Decompressed length 67108865 exceeds configured maximum 67108864", exception.getMessage());
  }

  @ParameterizedTest
  @MethodSource("decompressorsWithLength")
  public void inputShorterThanLengthPrefix(LZ4DecompressorWithLength decompressor) {
    for (int i = 0; i < 4; i++) {
      int length = i;
      byte[] src = new byte[length];
      Arrays.fill(src, (byte) 1);
      // the same bytes at an offset
      byte[] padded = new byte[2 + length];
      System.arraycopy(src, 0, padded, 2, length);
      byte[] dest = new byte[16];

      assertThrows(LZ4Exception.class, () -> decompressor.decompress(src));
      assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, 0));
      assertThrows(LZ4Exception.class, () -> decompressor.decompress(padded, 2, length));
      assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, dest));
      assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, 0, dest, 0));
      assertThrows(LZ4Exception.class, () -> decompressor.decompress(padded, 2, length, dest, 0));

      for (boolean direct : new boolean[] {false, true}) {
        ByteBuffer srcBuffer = direct ? ByteBuffer.allocateDirect(length) : ByteBuffer.allocate(length);
        srcBuffer.put(src).flip();
        ByteBuffer paddedBuffer = direct ? ByteBuffer.allocateDirect(padded.length) : ByteBuffer.allocate(padded.length);
        paddedBuffer.put(padded).flip();
        ByteBuffer destBuffer = direct ? ByteBuffer.allocateDirect(16) : ByteBuffer.allocate(16);

        assertThrows(LZ4Exception.class, () -> decompressor.decompress(srcBuffer, destBuffer));
        assertEquals(0, srcBuffer.position());
        assertEquals(0, destBuffer.position());
        assertThrows(LZ4Exception.class, () -> decompressor.decompress(srcBuffer, 0, destBuffer, 0));
        assertThrows(LZ4Exception.class, () -> decompressor.decompress(paddedBuffer, 2, length, destBuffer, 0));
      }
    }
  }

  @Test
  public void safeInputShorterThanLengthPrefixWithTrailingBytes() {
    LZ4DecompressorWithLength decompressor =
      new LZ4DecompressorWithLength(LZ4Factory.safeInstance().safeDecompressor());
    // srcLen bytes are too short for the length prefix, even though src has more bytes after them
    byte[] src = new byte[8];
    byte[] dest = new byte[16];
    for (int srcLen = 0; srcLen < 4; srcLen++) {
      int len = srcLen;
      assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, 0, len));
      assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, 0, len, dest, 0));
      assertThrows(LZ4Exception.class,
        () -> decompressor.decompress(ByteBuffer.wrap(src), 0, len, ByteBuffer.wrap(dest), 0));
      ByteBuffer limited = ByteBuffer.wrap(src, 0, len);
      assertThrows(LZ4Exception.class, () -> decompressor.decompress(limited, ByteBuffer.wrap(dest)));
    }
  }

  @ParameterizedTest
  @MethodSource("decompressorsWithLength")
  public void destinationBufferLimitsDecompressedLength(LZ4DecompressorWithLength decompressor) {
    LZ4Factory factory = LZ4Factory.safeInstance();
    byte[] compressed = new LZ4CompressorWithLength(factory.fastCompressor()).compress(new byte[16]);

    byte[] destination = new byte[16];
    LZ4Exception exception = assertThrows(LZ4Exception.class,
      () -> decompressor.decompress(compressed, 0, destination, 1));
    assertEquals("Decompressed length 16 exceeds destination length 15", exception.getMessage());

    ByteBuffer movingSrc = ByteBuffer.wrap(compressed);
    ByteBuffer movingDest = ByteBuffer.allocate(15);
    exception = assertThrows(LZ4Exception.class,
      () -> decompressor.decompress(movingSrc, movingDest));
    assertEquals("Decompressed length 16 exceeds destination length 15", exception.getMessage());
    assertEquals(0, movingSrc.position());
    assertEquals(0, movingDest.position());

    ByteBuffer indexedSrc = ByteBuffer.wrap(compressed);
    ByteBuffer indexedDest = ByteBuffer.allocate(16);
    exception = assertThrows(LZ4Exception.class,
      () -> decompressor.decompress(indexedSrc, 0, indexedDest, 1));
    assertEquals("Decompressed length 16 exceeds destination length 15", exception.getMessage());
    assertEquals(0, indexedSrc.position());
    assertEquals(0, indexedDest.position());
  }

  @ParameterizedTest
  @MethodSource("decompressorsWithLength")
  public void byteBufferSourceOffsetIgnoresPosition(LZ4DecompressorWithLength decompressor) {
    LZ4Factory factory = LZ4Factory.safeInstance();
    byte[] original = new byte[64];
    for (int i = 0; i < original.length; i++) {
      original[i] = (byte) (i % 7);
    }
    byte[] compressed = new LZ4CompressorWithLength(factory.fastCompressor()).compress(original);
    int srcOff = 3;

    for (boolean direct : new boolean[] {false, true}) {
      ByteBuffer src = direct
        ? ByteBuffer.allocateDirect(srcOff + compressed.length)
        : ByteBuffer.allocate(srcOff + compressed.length);
      src.position(srcOff);
      src.put(compressed);
      src.clear();
      for (int position : new int[] {0, 1, srcOff, src.limit()}) {
        src.position(position);
        ByteBuffer dest = direct ? ByteBuffer.allocateDirect(original.length) : ByteBuffer.allocate(original.length);
        decompressor.decompress(src, srcOff, dest, 0);
        assertEquals(position, src.position());
        assertEquals(0, dest.position());
        byte[] decompressed = new byte[original.length];
        dest.get(decompressed);
        assertArrayEquals(original, decompressed);
      }
    }
  }

  @ParameterizedTest
  @MethodSource("limitedDecompressorsWithLength")
  public void configuredMaximumOnlyLimitsAllocatedOutput(LZ4DecompressorWithLength decompressor) {
    LZ4Factory factory = LZ4Factory.safeInstance();
    byte[] compressed = new LZ4CompressorWithLength(factory.fastCompressor()).compress(new byte[16]);

    LZ4Exception exception = assertThrows(LZ4Exception.class, () -> decompressor.decompress(compressed));
    assertEquals("Decompressed length 16 exceeds configured maximum 15", exception.getMessage());

    byte[] destination = new byte[16];
    decompressor.decompress(compressed, destination);
    assertArrayEquals(new byte[16], destination);
  }

  @Test
  public void configuredMaximumValidation() {
    LZ4Factory factory = LZ4Factory.safeInstance();
    assertThrows(IllegalArgumentException.class,
      () -> new LZ4DecompressorWithLength(factory.fastDecompressor(), -1));
    assertThrows(IllegalArgumentException.class,
      () -> new LZ4DecompressorWithLength(factory.safeDecompressor(), -1));

    byte[] compressed = new LZ4CompressorWithLength(factory.fastCompressor()).compress(new byte[0]);
    assertArrayEquals(new byte[0],
      new LZ4DecompressorWithLength(factory.fastDecompressor(), 0).decompress(compressed));
    assertArrayEquals(new byte[0],
      new LZ4DecompressorWithLength(factory.safeDecompressor(), 0).decompress(compressed));

    compressed = new LZ4CompressorWithLength(factory.fastCompressor()).compress(new byte[16]);
    assertArrayEquals(new byte[16],
      new LZ4DecompressorWithLength(factory.fastDecompressor(), 16).decompress(compressed));
    assertArrayEquals(new byte[16],
      new LZ4DecompressorWithLength(factory.safeDecompressor(), 16).decompress(compressed));
  }

  @ParameterizedTest
  @MethodSource("fastDecompressors")
  public void beyondBufferCapacity(LZ4FastDecompressor fastDecompressor) {
    byte[] compressed = {
      // one frame with 4x literal 0x77 and a copy of the same
      (byte) 0x40,
      0x77, 0x77, 0x77, 0x77,
      0x04,
      0x00,
      // one frame with 8x literal 0x66
      (byte) 0x80,
      0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
      0x00,
      0x00
    };
    byte[] output = new byte[16];

    // normal decompression. so far so good.
    fastDecompressor.decompress(ByteBuffer.wrap(compressed), ByteBuffer.wrap(output));
    assertEquals(0x77, output[0]);
    assertEquals(0x66, output[8]);

    // but if we only pass half the input size, we should get an error
    assertThrows(LZ4Exception.class, () -> fastDecompressor.decompress(ByteBuffer.wrap(compressed, 0, 7).slice(), 0, ByteBuffer.wrap(output), 0, 16));
  }

  // Note: For JNI decompressor this might not actually overflow because it uses larger variable types,
  // but instead fails because the input is incomplete
  @ParameterizedTest
  @MethodSource("allDecompressors")
  public void literalLenOverflow(FallibleDecompressor decompressor) {
    ByteArrayOutputStream inputWriter = new ByteArrayOutputStream();
    // Token
    inputWriter.write((byte) 0b1111_0000);
    // Causes overflow for `literalLen`
    byte[] literalLenBytes = new byte[Integer.MAX_VALUE / 255 + 1]; // ~9MB
    Arrays.fill(literalLenBytes, (byte) 255);
    inputWriter.writeBytes(literalLenBytes);
    inputWriter.write(1);

    inputWriter.writeBytes(new byte[20]);

    byte[] input = inputWriter.toByteArray();
    byte[] output = new byte[2055];
    assertThrows(LZ4Exception.class, () -> decompressor.decompress(input, output));
  }

  // Note: For JNI decompressor this might not actually overflow because it uses larger variable types,
  // but instead fails because the input is incomplete
  @ParameterizedTest
  @MethodSource("allDecompressors")
  public void matchLenOverflow(FallibleDecompressor decompressor) {
    ByteArrayOutputStream inputWriter = new ByteArrayOutputStream();
    // Token
    inputWriter.write((byte) 0b0000_1111);
    // matchDec
    inputWriter.writeBytes(new byte[2]);

    // Causes overflow for `matchLen`
    byte[] matchLenBytes = new byte[Integer.MAX_VALUE / 255 + 1]; // ~9MB
    Arrays.fill(matchLenBytes, (byte) 255);
    inputWriter.writeBytes(matchLenBytes);
    inputWriter.write(1);

    // `matchLen` overflow only causes out-of-bounds access during next iteration

    // Token
    inputWriter.write(255);
    // Arbitrary literal data
    inputWriter.writeBytes(new byte[1000]);

    byte[] input = inputWriter.toByteArray();
    byte[] output = new byte[2055];
    assertThrows(LZ4Exception.class, () -> decompressor.decompress(input, output));
  }

  static Stream<Object[]> copyBeyondOutputInputs() {
    return allDecompressors()
      .flatMap(decompressor ->
        IntStream.range(0, 14).boxed().flatMap(dec ->
          IntStream.range(dec, 14).mapToObj(len -> new Object[]{decompressor, dec.byteValue(), len})));
  }

  @ParameterizedTest
  @MethodSource("copyBeyondOutputInputs")
  public void copyBeyondOutput(FallibleDecompressor decompressor, byte dec, int len) {
    byte[] compressed = {
      // padding frame (14 bytes)
      (byte) 0xe0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
      // copy len bytes (+ 4 MIN_MATCH) from -dec
      (byte) len, dec, 0,
      // padding frame (12 bytes)
      (byte) 0xc0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
    };
    byte[] output = new byte[14 + MIN_MATCH + len + MIN_MATCH + 12];
    Arrays.fill(output, (byte) 0x77);

    decompressor.decompress(compressed, output);

    assertArrayEquals(new byte[output.length], output); // should be all zero
  }

  /**
   * Buffer kinds for the {@link ByteBuffer} overloads of {@link LZ4SafeDecompressor}. The JNI decompressor takes
   * separate branches for heap and direct buffers.
   */
  enum BufferKind {
    HEAP,
    /** Heap buffer with non-zero {@link ByteBuffer#arrayOffset()}. */
    HEAP_SLICE,
    DIRECT;

    ByteBuffer wrap(byte[] data) {
      ByteBuffer buffer;
      switch (this) {
        case HEAP:
          return ByteBuffer.wrap(data.clone());
        case HEAP_SLICE:
          buffer = ByteBuffer.allocate(data.length + 5);
          buffer.position(5);
          buffer = buffer.slice();
          break;
        case DIRECT:
          buffer = ByteBuffer.allocateDirect(data.length);
          break;
        default:
          throw new AssertionError();
      }
      buffer.put(data);
      buffer.clear();
      return buffer;
    }
  }

  /**
   * Source and destination kinds to test: {@code {null, null}} for the {@code byte[]} overload, and every
   * combination of {@link BufferKind}s.
   */
  private static List<BufferKind[]> bufferKinds() {
    List<BufferKind[]> kinds = new ArrayList<>();
    kinds.add(new BufferKind[]{null, null});
    for (BufferKind srcKind : BufferKind.values()) {
      for (BufferKind destKind : BufferKind.values()) {
        kinds.add(new BufferKind[]{srcKind, destKind});
      }
    }
    return kinds;
  }

  /**
   * Decompresses {@code src} into {@code dest} using the given kinds (see {@link #bufferKinds()}). For buffers,
   * the destination contents are copied back into {@code dest}, also if decompression fails.
   */
  private static int decompressInto(LZ4SafeDecompressor decompressor, BufferKind[] kinds, byte[] src,
                                    byte[] dest, int destOff, int maxDestLen) {
    if (kinds[1] == null) {
      return decompressor.decompress(src, 0, src.length, dest, destOff, maxDestLen);
    }
    ByteBuffer srcBuf = kinds[0].wrap(src);
    ByteBuffer destBuf = kinds[1].wrap(dest);
    try {
      int result = decompressor.decompress(srcBuf, 0, srcBuf.remaining(), destBuf, destOff, maxDestLen);
      assertEquals(0, srcBuf.position());
      assertEquals(0, destBuf.position());
      return result;
    } finally {
      destBuf.duplicate().get(dest);
    }
  }

  /**
   * Decompresses {@code compressed} with every destination offset, padding and kind, and checks that the output
   * matches the Java safe decompressor and that no bytes outside the output range are touched.
   */
  private static void checkSafeDecompression(LZ4SafeDecompressor decompressor, byte[] compressed) {
    LZ4SafeDecompressor reference = LZ4Factory.safeInstance().safeDecompressor();
    byte[] expected = reference.decompress(compressed, 1024);
    assertArrayEquals(new byte[expected.length], expected); // should be all zero

    int guard = 8;
    for (int destOff : new int[]{0, 8}) {
      for (int padding : new int[]{0, 64}) {
        int maxDestLen = expected.length + padding;
        for (BufferKind[] kinds : bufferKinds()) {
          String msg = Arrays.toString(kinds) + " destOff=" + destOff + " padding=" + padding;
          byte[] dest = new byte[destOff + maxDestLen + guard];
          Arrays.fill(dest, (byte) 0x77);
          assertEquals(expected.length, decompressInto(decompressor, kinds, compressed, dest, destOff, maxDestLen),
            msg);
          for (int i = 0; i < destOff; i++) {
            assertEquals((byte) 0x77, dest[i], msg);
          }
          assertArrayEquals(expected, Arrays.copyOfRange(dest, destOff, destOff + expected.length), msg);
          for (int i = destOff + maxDestLen; i < dest.length; i++) {
            assertEquals((byte) 0x77, dest[i], msg);
          }
        }
      }
    }
  }

  static Stream<Object[]> copyBeyondOutputSafeInputs() {
    return safeDecompressors()
      .flatMap(decompressor ->
        IntStream.range(0, 14).boxed().flatMap(dec ->
          IntStream.range(dec, 14).mapToObj(len -> new Object[]{decompressor, dec.byteValue(), len})));
  }

  /**
   * Like {@link #copyBeyondOutput}, but with non-zero destination offsets, larger destinations, and all buffer
   * kinds. Note that the native decompressor decodes the {@code dec} match of this input in its safe loop, because
   * too little input follows it; see {@link #matchInFastLoop} for the fast loop.
   */
  @ParameterizedTest
  @MethodSource("copyBeyondOutputSafeInputs")
  public void copyBeyondOutputSafe(LZ4SafeDecompressor decompressor, byte dec, int len) {
    byte[] compressed = {
      // padding frame (14 bytes)
      (byte) 0xe0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
      // copy len bytes (+ 4 MIN_MATCH) from -dec
      (byte) len, dec, 0,
      // padding frame (12 bytes)
      (byte) 0xc0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
    };
    checkSafeDecompression(decompressor, compressed);
  }

  static Stream<Object[]> matchInFastLoopInputs() {
    // match lengths up to 18 fit in the token, longer ones need an extra length byte
    int[] matchLens = IntStream.concat(IntStream.rangeClosed(MIN_MATCH, 20), IntStream.of(36, 64)).toArray();
    return safeDecompressors()
      .flatMap(decompressor ->
        IntStream.rangeClosed(0, 14).boxed().flatMap(dec ->
          Arrays.stream(matchLens).mapToObj(matchLen -> new Object[]{decompressor, dec, matchLen})));
  }

  /**
   * Matches with small (including 0) offsets, decoded by the fast loop of the native decompressor.
   *
   * <p>The fast loop of {@code LZ4_decompress_generic} in lz4.c decodes a sequence only if at least
   * {@code FASTLOOP_SAFE_DISTANCE} (64) bytes of output space remain after the match, and (for short literal runs)
   * at least 17 bytes of input remain after the token. The trailing run of 16 last literals uses an extra length
   * byte, so the input after the match token is always long enough, and with 64 bytes of padding the output space
   * is large enough too. Without padding, the match is decoded by the safe loop instead.
   */
  @ParameterizedTest
  @MethodSource("matchInFastLoopInputs")
  public void matchInFastLoop(LZ4SafeDecompressor decompressor, int dec, int matchLen) {
    ByteArrayOutputStream inputWriter = new ByteArrayOutputStream();
    int matchToken = Math.min(matchLen - MIN_MATCH, 15);
    // 14 zero literals, then copy matchLen bytes from -dec
    inputWriter.write(0xe0 | matchToken);
    inputWriter.write(new byte[14], 0, 14);
    inputWriter.write(dec);
    inputWriter.write(0);
    if (matchToken == 15) {
      inputWriter.write(matchLen - MIN_MATCH - 15);
    }
    // 16 zero last literals
    inputWriter.write(0xf0);
    inputWriter.write(1);
    inputWriter.write(new byte[16], 0, 16);

    checkSafeDecompression(decompressor, inputWriter.toByteArray());
  }

  private static byte[] backReferenceInput(int literals, int offset) {
    ByteArrayOutputStream inputWriter = new ByteArrayOutputStream();
    // literals, then a match of MIN_MATCH bytes
    inputWriter.write(literals << 4);
    for (int i = 0; i < literals; i++) {
      inputWriter.write('A');
    }
    inputWriter.write(offset);
    inputWriter.write(offset >>> 8);
    // 16 last literals, enough for the native decompressor to decode the match in its fast loop (see
    // matchInFastLoop)
    inputWriter.write(0xf0);
    inputWriter.write(1);
    for (int i = 0; i < 16; i++) {
      inputWriter.write('B');
    }
    return inputWriter.toByteArray();
  }

  /**
   * A match must not reference bytes before {@code destOff}, even if they are within the destination.
   */
  @ParameterizedTest
  @MethodSource("safeDecompressors")
  public void backReferenceBeforeDestOff(LZ4SafeDecompressor decompressor) {
    int destOff = 8;
    for (int literals : new int[]{1, 4, 8}) {
      int outputLen = literals + MIN_MATCH + 16;
      for (int padding : new int[]{0, 64}) {
        int maxDestLen = outputLen + padding;
        for (BufferKind[] kinds : bufferKinds()) {
          // control: a match offset within the bytes written so far is fine
          byte[] valid = backReferenceInput(literals, literals);
          byte[] expected = new byte[outputLen];
          LZ4Factory.safeInstance().safeDecompressor().decompress(valid, expected);
          byte[] dest = new byte[destOff + maxDestLen];
          assertEquals(outputLen, decompressInto(decompressor, kinds, valid, dest, destOff, maxDestLen));
          assertArrayEquals(expected, Arrays.copyOfRange(dest, destOff, destOff + outputLen));

          for (int offset : new int[]{literals + 1, literals + destOff, literals + destOff + 1, 1000}) {
            String msg = Arrays.toString(kinds) + " literals=" + literals + " offset=" + offset + " padding=" + padding;
            byte[] input = backReferenceInput(literals, offset);
            byte[] failDest = new byte[destOff + maxDestLen];
            Arrays.fill(failDest, (byte) 0x77);
            assertThrows(LZ4Exception.class,
              () -> decompressInto(decompressor, kinds, input, failDest, destOff, maxDestLen), msg);
            for (int i = 0; i < destOff; i++) {
              assertEquals((byte) 0x77, failDest[i], msg);
            }
          }
        }
      }
    }
  }

  private static final int BLOCK_OFF = 3;
  private static final byte FILLER = '#';

  private static Stream<LZ4FastDecompressor> allFastDecompressors() {
    // the inputs of these tests are followed by enough data that the native decompressor stays in the buffer
    return Stream.concat(fastDecompressors(), Stream.of(LZ4Factory.nativeInsecureInstance().fastDecompressor()));
  }

  private static Stream<Arguments> fastDecompressorsAndSources() {
    List<Function<byte[], ByteBuffer>> sources = List.of(
      ByteBuffer::wrap,
      bytes -> ByteBuffer.allocate(bytes.length + 5).position(5).slice().put(bytes),
      bytes -> ByteBuffer.wrap(bytes).asReadOnlyBuffer(),
      bytes -> ByteBuffer.allocateDirect(bytes.length).put(bytes),
      bytes -> ByteBuffer.allocateDirect(bytes.length + 5).position(5).slice().put(bytes),
      bytes -> ByteBuffer.allocateDirect(bytes.length).put(bytes).asReadOnlyBuffer()
    );
    return allFastDecompressors().flatMap(decompressor -> sources.stream().flatMap(source ->
      Stream.of(false, true).map(directDest -> Arguments.of(decompressor, source, directDest))));
  }

  // BLOCK_OFF bytes, the block, which ends at the limit, and filler up to the capacity
  private static ByteBuffer blockBeforeFiller(Function<byte[], ByteBuffer> source, byte[] block) {
    byte[] bytes = new byte[512];
    Arrays.fill(bytes, FILLER);
    System.arraycopy(block, 0, bytes, BLOCK_OFF, block.length);
    return source.apply(bytes).clear().position(BLOCK_OFF).limit(BLOCK_OFF + block.length);
  }

  private static ByteBuffer allocate(boolean direct, int len) {
    return direct ? ByteBuffer.allocateDirect(len) : ByteBuffer.allocate(len);
  }

  private static void assertNoFiller(LZ4FastDecompressor decompressor, ByteBuffer dest) {
    if (decompressor instanceof LZ4JNIFastDecompressor) {
      return; // only checks the number of bytes read after decompressing
    }
    for (int i = 0; i < dest.capacity(); i++) {
      assertNotEquals(FILLER, dest.get(i));
    }
  }

  /** The block declares more literals than there are before the limit of the source buffer. */
  @ParameterizedTest
  @MethodSource("fastDecompressorsAndSources")
  public void fastDecompressorLiteralsPastLimit(LZ4FastDecompressor decompressor, Function<byte[], ByteBuffer> source, boolean directDest) {
    int destLen = 200;
    byte[] block = {(byte) 0xF0, (byte) (destLen - 15), 'a', 'a', 'a'};

    ByteBuffer src = blockBeforeFiller(source, block);
    ByteBuffer dest = allocate(directDest, destLen);
    assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, BLOCK_OFF, dest, 0, destLen));
    assertNoFiller(decompressor, dest);

    assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, dest));
    assertEquals(BLOCK_OFF, src.position());
    assertEquals(0, dest.position());
    assertNoFiller(decompressor, dest);
  }

  /** The block is valid, but the limit of the source buffer cuts off its end. */
  @ParameterizedTest
  @MethodSource("fastDecompressorsAndSources")
  public void fastDecompressorTruncatedByLimit(LZ4FastDecompressor decompressor, Function<byte[], ByteBuffer> source, boolean directDest) {
    byte[] block = LZ4Factory.safeInstance().fastCompressor().compress(new byte[100]);
    for (int len = 0; len < block.length; len++) {
      ByteBuffer src = blockBeforeFiller(source, block).limit(BLOCK_OFF + len);
      ByteBuffer dest = allocate(directDest, 100);
      assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, BLOCK_OFF, dest, 0, 100), "length " + len);
    }
  }

  @ParameterizedTest
  @MethodSource("fastDecompressorsAndSources")
  public void fastDecompressorBlockEndsAtLimit(LZ4FastDecompressor decompressor, Function<byte[], ByteBuffer> source, boolean directDest) {
    byte[] original = "abcdefabcdefabcdefabcdefabcdef, and some literals".getBytes(StandardCharsets.US_ASCII);
    byte[] block = LZ4Factory.safeInstance().fastCompressor().compress(original);
    byte[] restored = new byte[original.length];

    ByteBuffer src = blockBeforeFiller(source, block);
    ByteBuffer dest = allocate(directDest, original.length);
    assertEquals(block.length, decompressor.decompress(src, BLOCK_OFF, dest, 0, original.length));
    dest.get(restored).clear();
    assertArrayEquals(original, restored);

    dest = allocate(directDest, original.length);
    decompressor.decompress(src, dest);
    assertEquals(0, src.remaining());
    assertEquals(0, dest.remaining());
    dest.flip().get(restored);
    assertArrayEquals(original, restored);
  }

  @ParameterizedTest
  @MethodSource("allFastDecompressors")
  public void fastDecompressorWithLengthPastLimit(LZ4FastDecompressor fastDecompressor) {
    LZ4DecompressorWithLength decompressor = new LZ4DecompressorWithLength(fastDecompressor);
    byte[] block = {(byte) 200, 0, 0, 0, (byte) 0xF0, (byte) (200 - 15), 'a', 'a', 'a'};
    ByteBuffer src = blockBeforeFiller(ByteBuffer::wrap, block);
    ByteBuffer dest = ByteBuffer.allocate(200);
    assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, BLOCK_OFF, dest, 0));
    assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, dest));
    assertNoFiller(fastDecompressor, dest);
  }

  @ParameterizedTest
  @MethodSource("allDecompressorsWithLength")
  public void destinationLimitLimitsDecompressedLength(LZ4DecompressorWithLength decompressor) {
    byte[] original = new byte[16];
    Arrays.fill(original, (byte) 'a');
    byte[] compressed = new LZ4CompressorWithLength(LZ4Factory.safeInstance().fastCompressor()).compress(original);
    for (boolean direct : new boolean[] {false, true}) {
      ByteBuffer src = direct ? ByteBuffer.allocateDirect(compressed.length) : ByteBuffer.allocate(compressed.length);
      src.put(compressed).flip();
      ByteBuffer dest = direct ? ByteBuffer.allocateDirect(64) : ByteBuffer.allocate(64);

      dest.limit(3 + 15);
      LZ4Exception exception = assertThrows(LZ4Exception.class, () -> decompressor.decompress(src, 0, dest, 3));
      assertEquals("Decompressed length 16 exceeds destination length 15", exception.getMessage());
      exception = assertThrows(LZ4Exception.class,
        () -> decompressor.decompress(src, 0, compressed.length, dest, 3));
      assertEquals("Decompressed length 16 exceeds destination length 15", exception.getMessage());
      byte[] content = new byte[64];
      dest.duplicate().clear().get(content);
      assertArrayEquals(new byte[64], content);

      dest.limit(3 + 16);
      decompressor.decompress(src, 0, dest, 3);
      byte[] restored = new byte[16];
      dest.duplicate().position(3).get(restored);
      assertArrayEquals(original, restored);

      dest.put(3, new byte[16]);
      decompressor.decompress(src, 0, compressed.length, dest, 3);
      dest.duplicate().position(3).get(restored);
      assertArrayEquals(original, restored);
    }
  }

  private static Stream<LZ4DecompressorWithLength> allDecompressorsWithLength() {
    return Stream.concat(allFastDecompressors().map(LZ4DecompressorWithLength::new),
      safeDecompressors().map(LZ4DecompressorWithLength::new));
  }
}
