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

import net.jpountz.util.ByteBufferUtils;
import net.jpountz.util.SafeUtils;

/**
 * {@link LZ4SafeDecompressor} implemented with JNI bindings to the original C
 * implementation of LZ4.
 */
final class LZ4JNISafeDecompressor extends LZ4SafeDecompressor {

  public static final LZ4JNISafeDecompressor INSTANCE = new LZ4JNISafeDecompressor();
  private static LZ4SafeDecompressor SAFE_INSTANCE;

  /**
   * Maps a negative return value of the native {@code LZ4_decompress_safe} / {@code LZ4_decompress_fast} to an
   * exception message. Since lz4 1.11.0, these are fixed error codes rather than an encoded input position.
   */
  static String errorMessage(int errorCode) {
    switch (errorCode) {
      case -2:
        return "Malformed input or destination buffer too small";
      case -3:
        return "Malformed input: invalid match offset";
      default:
        return "Malformed input";
    }
  }

  @Override
  public final int decompress(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen) {
    SafeUtils.checkRange(src, srcOff, srcLen);
    SafeUtils.checkRange(dest, destOff, maxDestLen);
    final int result = LZ4JNI.LZ4_decompress_safe(src, null, srcOff, srcLen, dest, null, destOff, maxDestLen);
    if (result < 0) {
      throw new LZ4Exception(errorMessage(result));
    }
    return result;
  }

  @Override
  public final int decompressWithPrefix(byte[] src, int srcOff, int srcLen, byte[] dest, int destOff, int maxDestLen, int prefixLen) {
    SafeUtils.checkRange(src, srcOff, srcLen);
    SafeUtils.checkRange(dest, destOff, maxDestLen);
    SafeUtils.checkRange(dest, destOff - prefixLen, prefixLen);
    final int result;
    try {
      result = LZ4JNI.LZ4_decompress_safe_usingDict(src, null, srcOff, srcLen, dest, null, destOff, maxDestLen, prefixLen);
    } catch (UnsatisfiedLinkError e) {
      // an older native library loaded from java.library.path lacks this function. Linked blocks were unsupported
      // before it was added, so fail like other unsupported input rather than with an Error.
      throw new LZ4Exception("The loaded native library does not support linked blocks", e);
    }
    if (result < 0) {
      throw new LZ4Exception(errorMessage(result));
    }
    return result;
  }

  @Override
  public int decompress(ByteBuffer src, int srcOff, int srcLen, ByteBuffer dest, int destOff, int maxDestLen) {
    ByteBufferUtils.checkNotReadOnly(dest);
    ByteBufferUtils.checkRange(src, srcOff, srcLen);
    ByteBufferUtils.checkRange(dest, destOff, maxDestLen);

    if ((src.hasArray() || src.isDirect()) && (dest.hasArray() || dest.isDirect())) {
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

      final int result = LZ4JNI.LZ4_decompress_safe(srcArr, srcBuf, srcOff, srcLen, destArr, destBuf, destOff, maxDestLen);
      if (result < 0) {
        throw new LZ4Exception(errorMessage(result));
      }
      return result;
    } else {
      LZ4SafeDecompressor safeInstance = SAFE_INSTANCE;
      if (safeInstance == null) {
        safeInstance = SAFE_INSTANCE = LZ4Factory.safeInstance().safeDecompressor();
      }
      return safeInstance.decompress(src, srcOff, srcLen, dest, destOff, maxDestLen);
    }
  }

  @Override
  public int decompressWithPrefix(ByteBuffer src, int srcOff, int srcLen, ByteBuffer dest, int destOff, int maxDestLen, int prefixLen) {
    ByteBufferUtils.checkNotReadOnly(dest);
    ByteBufferUtils.checkRange(src, srcOff, srcLen);
    ByteBufferUtils.checkRange(dest, destOff, maxDestLen);
    ByteBufferUtils.checkRange(dest, destOff - prefixLen, prefixLen);

    if ((src.hasArray() || src.isDirect()) && (dest.hasArray() || dest.isDirect())) {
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

      final int result;
      try {
        result = LZ4JNI.LZ4_decompress_safe_usingDict(srcArr, srcBuf, srcOff, srcLen, destArr, destBuf, destOff, maxDestLen, prefixLen);
      } catch (UnsatisfiedLinkError e) {
        throw new LZ4Exception("The loaded native library does not support linked blocks", e);
      }
      if (result < 0) {
        throw new LZ4Exception(errorMessage(result));
      }
      return result;
    } else {
      LZ4SafeDecompressor safeInstance = SAFE_INSTANCE;
      if (safeInstance == null) {
        safeInstance = SAFE_INSTANCE = LZ4Factory.safeInstance().safeDecompressor();
      }
      return safeInstance.decompressWithPrefix(src, srcOff, srcLen, dest, destOff, maxDestLen, prefixLen);
    }
  }

}
