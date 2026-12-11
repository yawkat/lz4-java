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

import java.nio.ByteBuffer;
import java.util.Arrays;

import net.jpountz.util.ByteBufferUtils;
import net.jpountz.util.SafeUtils;

/**
 * LZ4 decompressor that requires the size of the compressed data to be known.
 * <p>
 * Implementations of this class are usually a little slower than those of
 * {@link LZ4FastDecompressor} but do not require the size of the original data to
 * be known.
 */
public abstract class LZ4SafeDecompressor implements LZ4UnknownSizeDecompressor {

  /**
   * Decompresses <code>src[srcOff:srcOff+srcLen]</code> into
   * <code>dest[destOff:destOff+maxDestLen]</code> and returns the number of
   * decompressed bytes written into <code>dest</code>.
   *
   * @param src the compressed data
   * @param srcOff the start offset in src
   * @param srcLen the exact size of the compressed data
   * @param dest the destination buffer to store the decompressed data
   * @param destOff the start offset in dest
   * @param maxDestLen the maximum number of bytes to write in dest
   * @return the original input size
   * @throws LZ4Exception if maxDestLen is too small
   */
  public abstract int decompress(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen);

  /**
   * Decompresses <code>src[srcOff:srcOff+srcLen]</code> into
   * <code>dest[destOff:destOff+maxDestLen]</code> and returns the number of
   * decompressed bytes written into <code>dest</code>.
   * The positions and limits of the {@link ByteBuffer}s remain unchanged.
   *
   * @param src the compressed data
   * @param srcOff the start offset in src
   * @param srcLen the exact size of the compressed data
   * @param dest the destination buffer to store the decompressed data
   * @param destOff the start offset in dest
   * @param maxDestLen the maximum number of bytes to write in dest
   * @return the original input size
   * @throws LZ4Exception if maxDestLen is too small
   */
  public abstract int decompress(ByteBuffer src, int srcOff, int srcLen, ByteBuffer dest, int destOff, int maxDestLen);

  /**
   * Same as {@link #decompress(byte[], int, int, byte[], int, int)}, but matches in the compressed data may also
   * reference the <code>prefixLen</code> bytes immediately before <code>destOff</code> in <code>dest</code>,
   * <code>dest[destOff-prefixLen:destOff]</code>. These must hold the data decompressed before this block. This
   * decodes the linked blocks of the LZ4 frame format (block independence flag unset), or blocks compressed with
   * the previous data as a dictionary.
   * <p>
   * LZ4 matches reach back at most 65535 bytes, so a prefix longer than 64 KiB is allowed, but only its last 64 KiB
   * can be referenced. A match that starts before <code>destOff - prefixLen</code> is rejected. The prefix is only
   * read, never written. The same validation as for
   * {@link #decompress(byte[], int, int, byte[], int, int) decompress} applies to the rest of the input, and a
   * <code>prefixLen</code> of 0 decompresses like {@link #decompress(byte[], int, int, byte[], int, int) decompress}.
   * <p>
   * The implementations of {@link LZ4Factory} support a prefix. For compatibility, this method is not abstract:
   * other subclasses that do not override it only accept a <code>prefixLen</code> of 0, and throw an
   * {@link LZ4Exception} otherwise, after checking the arguments.
   *
   * @param src the compressed data
   * @param srcOff the start offset in src
   * @param srcLen the exact size of the compressed data
   * @param dest the destination buffer, which holds the prefix before destOff
   * @param destOff the start offset of the decompressed data in dest
   * @param maxDestLen the maximum number of bytes to write in dest
   * @param prefixLen the number of bytes before destOff that matches may reference
   * @return the number of decompressed bytes written into dest, as for
   *     {@link #decompress(byte[], int, int, byte[], int, int) decompress}
   * @throws LZ4Exception if the compressed data is malformed, references data before the prefix, or if maxDestLen
   *     is too small, or if this implementation does not support a prefix
   * @throws IllegalArgumentException if a length is negative, as for
   *     {@link #decompress(byte[], int, int, byte[], int, int) decompress}
   * @throws ArrayIndexOutOfBoundsException if an offset is out of range, as for
   *     {@link #decompress(byte[], int, int, byte[], int, int) decompress}, or if prefixLen is greater than destOff
   */
  public int decompressWithPrefix(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen, int prefixLen) {
    SafeUtils.checkRange(src, srcOff, srcLen);
    SafeUtils.checkRange(dest, destOff, maxDestLen);
    SafeUtils.checkRange(dest, destOff - prefixLen, prefixLen);
    if (prefixLen != 0) {
      throw new LZ4Exception(getClass().getName() + " does not support linked blocks");
    }
    return decompress(src, srcOff, srcLen, dest, destOff, maxDestLen);
  }

  /**
   * Same as {@link #decompress(ByteBuffer, int, int, ByteBuffer, int, int)}, but matches in the compressed data may
   * also reference the <code>prefixLen</code> bytes immediately before <code>destOff</code> in <code>dest</code>.
   * See {@link #decompressWithPrefix(byte[], int, int, byte[], int, int, int)} for details. Heap and direct buffers are
   * supported. Offsets are absolute, and the positions and limits of the {@link ByteBuffer}s remain unchanged. The
   * ranges, including the prefix, should lie within the limits of the buffers: the arguments are checked against
   * the capacities, but the Java implementations do not access data beyond the limits.
   *
   * @param src the compressed data
   * @param srcOff the start offset in src
   * @param srcLen the exact size of the compressed data
   * @param dest the destination buffer, which holds the prefix before destOff
   * @param destOff the start offset of the decompressed data in dest
   * @param maxDestLen the maximum number of bytes to write in dest
   * @param prefixLen the number of bytes before destOff that matches may reference
   * @return the number of decompressed bytes written into dest, as for
   *     {@link #decompress(ByteBuffer, int, int, ByteBuffer, int, int) decompress}
   * @throws LZ4Exception if the compressed data is malformed, references data before the prefix, or if maxDestLen
   *     is too small, or if this implementation does not support a prefix
   * @throws IllegalArgumentException if a length is negative, as for
   *     {@link #decompress(ByteBuffer, int, int, ByteBuffer, int, int) decompress}
   * @throws ArrayIndexOutOfBoundsException if an offset is out of range, as for
   *     {@link #decompress(ByteBuffer, int, int, ByteBuffer, int, int) decompress}, or if prefixLen is greater than
   *     destOff
   * @throws java.nio.ReadOnlyBufferException if dest is read-only
   */
  public int decompressWithPrefix(ByteBuffer src, int srcOff, int srcLen, ByteBuffer dest, int destOff, int maxDestLen, int prefixLen) {
    ByteBufferUtils.checkNotReadOnly(dest);
    ByteBufferUtils.checkRange(src, srcOff, srcLen);
    ByteBufferUtils.checkRange(dest, destOff, maxDestLen);
    ByteBufferUtils.checkRange(dest, destOff - prefixLen, prefixLen);
    if (prefixLen != 0) {
      throw new LZ4Exception(getClass().getName() + " does not support linked blocks");
    }
    return decompress(src, srcOff, srcLen, dest, destOff, maxDestLen);
  }

  /**
   * Convenience method, equivalent to calling
   * {@link #decompress(byte[], int, int, byte[], int, int) decompress(src, srcOff, srcLen, dest, destOff, dest.length - destOff)}.
   *
   * @param src the compressed data
   * @param srcOff the start offset in src
   * @param srcLen the exact size of the compressed data
   * @param dest the destination buffer to store the decompressed data
   * @param destOff the start offset in dest
   * @return the original input size
   * @throws LZ4Exception if dest is too small
   */
  public final int decompress(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff) {
    return decompress(src, srcOff, srcLen, dest, destOff, dest.length - destOff);
  }

  /**
   * Convenience method, equivalent to calling
   * {@link #decompress(byte[], int, int, byte[], int) decompress(src, 0, src.length, dest, 0)}
   *
   * @param src the compressed data
   * @param dest the destination buffer to store the decompressed data
   * @return the original input size
   * @throws LZ4Exception if dest is too small
   */
  public final int decompress(byte[] src, byte[] dest) {
    return decompress(src, 0, src.length, dest, 0);
  }

  /**
   * Convenience method which returns <code>src[srcOff:srcOff+srcLen]</code>
   * decompressed.
   * <p><b><span style="color:red">Warning</span></b>: this method has an
   * important overhead due to the fact that it needs to allocate a buffer to
   * decompress into, and then needs to resize this buffer to the actual
   * decompressed length.</p>
   * <p>Here is how this method is implemented:</p>
   * <pre>
   * byte[] decompressed = new byte[maxDestLen];
   * final int decompressedLength = decompress(src, srcOff, srcLen, decompressed, 0, maxDestLen);
   * if (decompressedLength != decompressed.length) {
   *   decompressed = Arrays.copyOf(decompressed, decompressedLength);
   * }
   * return decompressed;
   * </pre>
   *
   * @param src the compressed data
   * @param srcOff the start offset in src
   * @param srcLen the exact size of the compressed data
   * @param maxDestLen the maximum number of bytes to write in dest
   * @return the decompressed data
   * @throws LZ4Exception if maxDestLen is too small
   */
  public final byte[] decompress(byte[] src, int srcOff, int srcLen, int maxDestLen) {
    byte[] decompressed = new byte[maxDestLen];
    final int decompressedLength = decompress(src, srcOff, srcLen, decompressed, 0, maxDestLen);
    if (decompressedLength != decompressed.length) {
      decompressed = Arrays.copyOf(decompressed, decompressedLength);
    }
    return decompressed;
  }

  /**
   * Convenience method, equivalent to calling
   * {@link #decompress(byte[], int, int, int) decompress(src, 0, src.length, maxDestLen)}.
   *
   * @param src the compressed data
   * @param maxDestLen the maximum number of bytes to write in dest
   * @return the decompressed data
   * @throws LZ4Exception if maxDestLen is too small
   */
  public final byte[] decompress(byte[] src, int maxDestLen) {
    return decompress(src, 0, src.length, maxDestLen);
  }

  /**
   * Decompresses <code>src</code> into <code>dest</code>. <code>src</code>'s
   * {@link ByteBuffer#remaining()} must be exactly the size of the compressed
   * data. This method moves the positions of the buffers.
   *
   * @param src the compressed data
   * @param dest the destination buffer to store the decompressed data
   * @throws LZ4Exception if dest is too small
   */
  public final void decompress(ByteBuffer src, ByteBuffer dest) {
    final int decompressed = decompress(src, src.position(), src.remaining(), dest, dest.position(), dest.remaining());
    src.position(src.limit());
    dest.position(dest.position() + decompressed);
  }

  @Override
  public String toString() {
    return getClass().getSimpleName();
  }

}
