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

import static net.jpountz.lz4.LZ4Constants.MAX_DISTANCE;

import net.jpountz.util.SafeUtils;

/**
 * Compresses the consecutive blocks of one stream, such as the linked blocks of a frame: each block may reference the
 * last 64 KiB of the blocks before it. Implementations keep their match finder state from block to block, so that a
 * block costs about the same as an independent one. Get one from {@link LZ4Compressor#linkedCompressor(int)}, and
 * {@link #close()} it when the stream ends. Not thread-safe.
 */
abstract class LZ4LinkedCompressor {

  final int maxBlockSize;

  LZ4LinkedCompressor(int maxBlockSize) {
    this.maxBlockSize = maxBlockSize;
  }

  /**
   * Compresses {@code src[srcOff:srcOff+srcLen]} as the next block of the stream, into
   * {@code dest[destOff:destOff+maxDestLen]}, and returns the compressed length. The block is part of the history of
   * the next blocks even if this fails, as in liblz4.
   *
   * @throws LZ4Exception if maxDestLen is too small
   * @throws IllegalArgumentException if srcLen is greater than the maximum block size
   */
  final int compress(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen) {
    SafeUtils.checkRange(src, srcOff, srcLen);
    SafeUtils.checkRange(dest, destOff, maxDestLen);
    if (srcLen > maxBlockSize) {
      throw new IllegalArgumentException("Block of " + srcLen + " bytes, larger than " + maxBlockSize);
    }
    return compressBlock(src, srcOff, srcLen, dest, destOff, maxDestLen);
  }

  // Same as compress, with the arguments checked
  abstract int compressBlock(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen);

  /** Releases the native memory of this compressor, if any. Can be called more than once. */
  void close() {
  }

  /**
   * Keeps the blocks in a window of the maximum block size plus 128 KiB, and compresses each block where it lies in the
   * window, after the data of the previous blocks. When the next block doesn't fit, the data moves to the start of the
   * window, by a multiple of 64 KiB that keeps at least the last 64 KiB: at most once per 64 KiB of data, and without
   * changing positions modulo 64 KiB.
   */
  abstract static class Windowed extends LZ4LinkedCompressor {

    private final byte[] window;
    private int end = 0; // end of the data in the window

    Windowed(int maxBlockSize) {
      super(maxBlockSize);
      window = new byte[maxBlockSize + 2 * MAX_DISTANCE];
    }

    @Override
    final int compressBlock(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen) {
      if (srcLen > window.length - end) {
        // end is at least 128 KiB here, so that shift is at least 64 KiB
        final int shift = (end - MAX_DISTANCE) & -MAX_DISTANCE;
        System.arraycopy(window, shift, window, 0, end - shift);
        end -= shift;
        shifted(shift);
      }
      System.arraycopy(src, srcOff, window, end, srcLen);
      final int off = end;
      // before compressing, so that the match finder state, which may already point into the block if this fails,
      // stays within the data
      end += srcLen;
      return compressInWindow(window, off, srcLen, dest, destOff, maxDestLen);
    }

    /**
     * Compresses {@code window[off:off+len]}, which may reference the data before it in the window. The arguments
     * are checked.
     */
    abstract int compressInWindow(byte[] window, int off, int len, byte[] dest, int destOff, int maxDestLen);

    /** Called when the data moved {@code shift} bytes towards the start of the window, a multiple of 64 KiB. */
    void shifted(int shift) {
    }
  }

  /**
   * Compresses each block with {@link LZ4Compressor#compressWithPrefix}, which indexes the 64 KiB before the block
   * again for every block. For compressors without a linked compressor of their own.
   */
  static final class WithPrefix extends Windowed {

    private final LZ4Compressor compressor;

    WithPrefix(LZ4Compressor compressor, int maxBlockSize) {
      super(maxBlockSize);
      this.compressor = compressor;
    }

    @Override
    int compressInWindow(byte[] window, int off, int len, byte[] dest, int destOff, int maxDestLen) {
      return compressor.compressWithPrefix(window, off, len, dest, destOff, maxDestLen, off);
    }
  }
}
