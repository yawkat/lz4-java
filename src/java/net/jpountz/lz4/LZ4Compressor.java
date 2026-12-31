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
 * LZ4 compressor.
 * <p>
 * Instances of this class are thread-safe.
 */
public abstract class LZ4Compressor {

  /**
   * Returns the maximum compressed length for an input of size <code>length</code>.
   *
   * @param length the input size in bytes
   * @return the maximum compressed length in bytes
   */
  @SuppressWarnings("static-method")
  public final int maxCompressedLength(int length) {
    return LZ4Utils.maxCompressedLength(length);
  }

  /**
   * Compresses <code>src[srcOff:srcOff+srcLen]</code> into
   * <code>dest[destOff:destOff+maxDestLen]</code> and returns the compressed
   * length.
   * <p>
   * This method will throw a {@link LZ4Exception} if this compressor is unable
   * to compress the input into less than <code>maxDestLen</code> bytes. To
   * prevent this exception to be thrown, you should make sure that
   * <code>maxDestLen &gt;= maxCompressedLength(srcLen)</code>.
   *
   * @param src the source data
   * @param srcOff the start offset in src
   * @param srcLen the number of bytes to compress
   * @param dest the destination buffer
   * @param destOff the start offset in dest
   * @param maxDestLen the maximum number of bytes to write in dest
   * @throws LZ4Exception if maxDestLen is too small
   * @return the compressed size
   */
  public abstract int compress(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen);

  /**
   * Compresses <code>src[srcOff:srcOff+srcLen]</code> into
   * <code>dest[destOff:destOff+maxDestLen]</code> and returns the compressed
   * length.
   * <p>
   * This method will throw a {@link LZ4Exception} if this compressor is unable
   * to compress the input into less than <code>maxDestLen</code> bytes. To
   * prevent this exception to be thrown, you should make sure that
   * <code>maxDestLen &gt;= maxCompressedLength(srcLen)</code>.
   * <p>
   * {@link ByteBuffer} positions remain unchanged.
   *
   * @param src the source data
   * @param srcOff the start offset in src
   * @param srcLen the number of bytes to compress
   * @param dest the destination buffer
   * @param destOff the start offset in dest
   * @param maxDestLen the maximum number of bytes to write in dest
   * @throws LZ4Exception if maxDestLen is too small
   * @return the compressed size
   */
  public abstract int compress(ByteBuffer src, int srcOff, int srcLen, ByteBuffer dest, int destOff, int maxDestLen);

  /**
   * Same as {@link #compress(byte[], int, int, byte[], int, int)}, but the compressed data may also reference the
   * <code>prefixLen</code> bytes immediately before <code>srcOff</code> in <code>src</code>,
   * <code>src[srcOff-prefixLen:srcOff]</code>. Only <code>src[srcOff:srcOff+srcLen]</code> is compressed. This writes
   * the linked blocks of the LZ4 frame format (block independence flag unset), with the data of the previous blocks
   * as prefix, or compresses with a dictionary placed before the data. Decompress the result with
   * {@link LZ4SafeDecompressor#decompressWithPrefix(byte[], int, int, byte[], int, int, int) decompressWithPrefix},
   * with the same prefix before the destination.
   * <p>
   * LZ4 matches reach back at most 65535 bytes, so a prefix longer than 64 KiB is allowed, but only its last 64 KiB
   * are used. The prefix is only read. A <code>prefixLen</code> of 0 compresses like
   * {@link #compress(byte[], int, int, byte[], int, int) compress}.
   * <p>
   * The implementations of {@link LZ4Factory} support a prefix. For compatibility, this method is not abstract:
   * other subclasses that do not override it only accept a <code>prefixLen</code> of 0, and throw an
   * {@link LZ4Exception} otherwise, after checking the arguments.
   *
   * @param src the source buffer, which holds the prefix before srcOff
   * @param srcOff the start offset of the data to compress in src
   * @param srcLen the number of bytes to compress
   * @param dest the destination buffer
   * @param destOff the start offset in dest
   * @param maxDestLen the maximum number of bytes to write in dest
   * @param prefixLen the number of bytes before srcOff that the compressed data may reference
   * @return the compressed size
   * @throws LZ4Exception if maxDestLen is too small, or if this implementation does not support a prefix
   * @throws IllegalArgumentException if a length is negative, as for
   *     {@link #compress(byte[], int, int, byte[], int, int) compress}
   * @throws ArrayIndexOutOfBoundsException if an offset is out of range, as for
   *     {@link #compress(byte[], int, int, byte[], int, int) compress}, or if prefixLen is greater than srcOff
   */
  public int compressWithPrefix(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen, int prefixLen) {
    SafeUtils.checkRange(src, srcOff, srcLen);
    SafeUtils.checkRange(dest, destOff, maxDestLen);
    SafeUtils.checkRange(src, srcOff - prefixLen, prefixLen);
    if (prefixLen != 0) {
      throw new LZ4Exception(getClass().getName() + " does not support compression with a prefix");
    }
    return compress(src, srcOff, srcLen, dest, destOff, maxDestLen);
  }

  /**
   * Same as {@link #compress(ByteBuffer, int, int, ByteBuffer, int, int)}, but the compressed data may also reference
   * the <code>prefixLen</code> bytes immediately before <code>srcOff</code> in <code>src</code>. See
   * {@link #compressWithPrefix(byte[], int, int, byte[], int, int, int)} for details. Heap and direct buffers are
   * supported. Offsets are absolute, and the positions and limits of the {@link ByteBuffer}s remain unchanged.
   *
   * @param src the source buffer, which holds the prefix before srcOff
   * @param srcOff the start offset of the data to compress in src
   * @param srcLen the number of bytes to compress
   * @param dest the destination buffer
   * @param destOff the start offset in dest
   * @param maxDestLen the maximum number of bytes to write in dest
   * @param prefixLen the number of bytes before srcOff that the compressed data may reference
   * @return the compressed size
   * @throws LZ4Exception if maxDestLen is too small, or if this implementation does not support a prefix
   * @throws IllegalArgumentException if a length is negative, as for
   *     {@link #compress(ByteBuffer, int, int, ByteBuffer, int, int) compress}
   * @throws ArrayIndexOutOfBoundsException if an offset is out of range, as for
   *     {@link #compress(ByteBuffer, int, int, ByteBuffer, int, int) compress}, or if prefixLen is greater than
   *     srcOff
   * @throws java.nio.ReadOnlyBufferException if dest is read-only
   */
  public int compressWithPrefix(ByteBuffer src, int srcOff, int srcLen, ByteBuffer dest, int destOff, int maxDestLen, int prefixLen) {
    ByteBufferUtils.checkNotReadOnly(dest);
    ByteBufferUtils.checkRange(src, srcOff, srcLen);
    ByteBufferUtils.checkRange(dest, destOff, maxDestLen);
    ByteBufferUtils.checkRange(src, srcOff - prefixLen, prefixLen);
    if (prefixLen != 0) {
      throw new LZ4Exception(getClass().getName() + " does not support compression with a prefix");
    }
    return compress(src, srcOff, srcLen, dest, destOff, maxDestLen);
  }

  /**
   * Returns a compressor for the linked blocks of one stream, of up to maxBlockSize bytes each, as
   * {@link LZ4FrameOutputStream} writes them. This one calls {@link #compressWithPrefix} for each block. The
   * implementations of {@link LZ4Factory} return one that keeps its state from block to block.
   */
  LZ4LinkedCompressor linkedCompressor(int maxBlockSize) {
    return new LZ4LinkedCompressor.WithPrefix(this, maxBlockSize);
  }

  /**
   * Convenience method, equivalent to calling
   * {@link #compress(byte[], int, int, byte[], int, int) compress(src, srcOff, srcLen, dest, destOff, dest.length - destOff)}.
   *
   * @param src the source data
   * @param srcOff the start offset in src
   * @param srcLen the number of bytes to compress
   * @param dest the destination buffer
   * @param destOff the start offset in dest
   * @throws LZ4Exception if dest is too small
   * @return the compressed size
   */
  public final int compress(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff) {
    return compress(src, srcOff, srcLen, dest, destOff, dest.length - destOff);
  }

  /**
   * Convenience method, equivalent to calling
   * {@link #compress(byte[], int, int, byte[], int) compress(src, 0, src.length, dest, 0)}.
   *
   * @param src the source data
   * @param dest the destination buffer
   * @throws LZ4Exception if dest is too small
   * @return the compressed size
   */
  public final int compress(byte[] src, byte[] dest) {
    return compress(src, 0, src.length, dest, 0);
  }

  /**
   * Convenience method which returns <code>src[srcOff:srcOff+srcLen]</code>
   * compressed.
   * <p><b><span style="color:red">Warning</span></b>: this method has an
   * important overhead due to the fact that it needs to allocate a buffer to
   * compress into, and then needs to resize this buffer to the actual
   * compressed length.</p>
   * <p>Here is how this method is implemented:</p>
   * <pre>
   * final int maxCompressedLength = maxCompressedLength(srcLen);
   * final byte[] compressed = new byte[maxCompressedLength];
   * final int compressedLength = compress(src, srcOff, srcLen, compressed, 0);
   * return Arrays.copyOf(compressed, compressedLength);
   * </pre>
   *
   * @param src the source data
   * @param srcOff the start offset in src
   * @param srcLen the number of bytes to compress
   * @return the compressed data
   */
  public final byte[] compress(byte[] src, int srcOff, int srcLen) {
    final int maxCompressedLength = maxCompressedLength(srcLen);
    final byte[] compressed = new byte[maxCompressedLength];
    final int compressedLength = compress(src, srcOff, srcLen, compressed, 0);
    return Arrays.copyOf(compressed, compressedLength);
  }

  /**
   * Convenience method, equivalent to calling
   * {@link #compress(byte[], int, int) compress(src, 0, src.length)}.
   *
   * @param src the source data
   * @return the compressed data
   */
  public final byte[] compress(byte[] src) {
    return compress(src, 0, src.length);
  }

  /**
   * Compresses <code>src</code> into <code>dest</code>. Calling this method
   * will update the positions of both {@link ByteBuffer}s.
   *
   * @param src the source data
   * @param dest the destination buffer
   * @throws LZ4Exception if dest is too small
   */
  public final void compress(ByteBuffer src, ByteBuffer dest) {
    final int cpLen = compress(src, src.position(), src.remaining(), dest, dest.position(), dest.remaining());
    src.position(src.limit());
    dest.position(dest.position() + cpLen);
  }

  @Override
  public String toString() {
    return getClass().getSimpleName();
  }

}
