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

/**
 * Compression with a prefix through liblz4, for the JNI compressors. The callers check the arguments and handle a
 * prefix of 0 with their own {@code compress}, which also works with an older native library.
 */
enum LZ4JNIPrefixCompression {
  ;

  // Set when the loaded native library lacks the prefix functions: an older library loaded from java.library.path.
  // Compression with a prefix then uses the Java implementation.
  static volatile boolean NO_NATIVE_PREFIX;

  /**
   * Compresses with {@code LZ4_compress_HC_continue} at {@code level} if {@code high}, else with
   * {@code LZ4_compress_fast_continue} at acceleration {@code level}.
   */
  static int compress(boolean high, int level, byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen, int prefixLen) {
    return compress(high, level, src, null, srcOff, srcLen, dest, null, destOff, maxDestLen, prefixLen);
  }

  /**
   * Same as {@link #compress(boolean, int, byte[], int, int, byte[], int, int, int)}, for buffers that are
   * array-backed or direct.
   */
  static int compress(boolean high, int level, ByteBuffer src, int srcOff, int srcLen, ByteBuffer dest, int destOff, int maxDestLen, int prefixLen) {
    byte[] srcArr = null, destArr = null;
    ByteBuffer srcBuf = null, destBuf = null;
    if (src.hasArray()) {
      srcArr = src.array();
      srcOff += src.arrayOffset();
    } else {
      assert src.isDirect();
      srcBuf = src;
    }
    if (dest.hasArray()) {
      destArr = dest.array();
      destOff += dest.arrayOffset();
    } else {
      assert dest.isDirect();
      destBuf = dest;
    }
    return compress(high, level, srcArr, srcBuf, srcOff, srcLen, destArr, destBuf, destOff, maxDestLen, prefixLen);
  }

  /**
   * Same as {@link #compress(boolean, int, byte[], int, int, byte[], int, int, int)}, with either the array or the
   * direct buffer of the source and of the destination set, as for the natives.
   */
  static int compress(boolean high, int level, byte[] srcArr, ByteBuffer srcBuf, int srcOff, int srcLen,
                      byte[] destArr, ByteBuffer destBuf, int destOff, int maxDestLen, int prefixLen) {
    if (!NO_NATIVE_PREFIX) {
      final int result;
      try {
        result = high
            ? LZ4JNI.LZ4_compress_HC_continue(srcArr, srcBuf, srcOff, srcLen, destArr, destBuf, destOff, maxDestLen, prefixLen, level)
            : LZ4JNI.LZ4_compress_fast_continue(srcArr, srcBuf, srcOff, srcLen, destArr, destBuf, destOff, maxDestLen, prefixLen, level);
      } catch (UnsatisfiedLinkError e) {
        NO_NATIVE_PREFIX = true;
        return compressJava(high, level, srcArr, srcBuf, srcOff, srcLen, destArr, destBuf, destOff, maxDestLen, prefixLen);
      }
      if (result <= 0) {
        throw new LZ4Exception("maxDestLen is too small");
      }
      return result;
    }
    return compressJava(high, level, srcArr, srcBuf, srcOff, srcLen, destArr, destBuf, destOff, maxDestLen, prefixLen);
  }

  private static int compressJava(boolean high, int level, byte[] srcArr, ByteBuffer srcBuf, int srcOff, int srcLen,
                                  byte[] destArr, ByteBuffer destBuf, int destOff, int maxDestLen, int prefixLen) {
    final LZ4Factory factory = LZ4Factory.safeInstance();
    final LZ4Compressor compressor = high ? factory.highCompressor(level) : factory.fastCompressor();
    if (srcArr != null && destArr != null) {
      return compressor.compressWithPrefix(srcArr, srcOff, srcLen, destArr, destOff, maxDestLen, prefixLen);
    }
    final ByteBuffer src = srcArr != null ? ByteBuffer.wrap(srcArr) : srcBuf;
    final ByteBuffer dest = destArr != null ? ByteBuffer.wrap(destArr) : destBuf;
    return compressor.compressWithPrefix(src, srcOff, srcLen, dest, destOff, maxDestLen, prefixLen);
  }
}
