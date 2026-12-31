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

/**
 * Linked blocks with liblz4, which keeps its stream and the last 64 KiB of the blocks in native memory, freed by
 * {@link #close()}.
 */
final class LZ4JNILinkedCompressor extends LZ4LinkedCompressor {

  private long statePtr;

  private LZ4JNILinkedCompressor(long statePtr, int maxBlockSize) {
    super(maxBlockSize);
    this.statePtr = statePtr;
  }

  /**
   * Returns a linked compressor with liblz4, HC at {@code level} if {@code high}, else fast at acceleration
   * {@code level}. If the native library is older and lacks the linked functions, falls back to {@code compressor},
   * through {@link LZ4Compressor#compressWithPrefix}.
   */
  static LZ4LinkedCompressor create(boolean high, int level, int maxBlockSize, LZ4Compressor compressor) {
    if (!LZ4JNIPrefixCompression.NO_NATIVE_PREFIX) {
      final long statePtr;
      try {
        statePtr = LZ4JNI.LZ4_createLinked(high, level, maxBlockSize);
      } catch (UnsatisfiedLinkError e) {
        LZ4JNIPrefixCompression.NO_NATIVE_PREFIX = true;
        return new WithPrefix(compressor, maxBlockSize);
      }
      if (statePtr == 0) {
        throw new LZ4Exception("Failed to allocate the LZ4 state of linked blocks");
      }
      return new LZ4JNILinkedCompressor(statePtr, maxBlockSize);
    }
    return new WithPrefix(compressor, maxBlockSize);
  }

  @Override
  int compressBlock(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen) {
    if (statePtr == 0) {
      throw new IllegalStateException("Linked compressor has been closed");
    }
    final int result = LZ4JNI.LZ4_compressLinked(statePtr, src, srcOff, srcLen, dest, destOff, maxDestLen);
    if (result <= 0) {
      throw new LZ4Exception("maxDestLen is too small");
    }
    return result;
  }

  @Override
  void close() {
    final long ptr = statePtr;
    statePtr = 0;
    LZ4JNI.LZ4_freeLinked(ptr);
  }
}
