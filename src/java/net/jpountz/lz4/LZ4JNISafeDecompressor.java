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
  // Set when the loaded native library lacks LZ4_decompress_safe_usingDict: an older library loaded from
  // java.library.path. Decompression with a prefix then uses the Java implementation.
  static volatile boolean NO_NATIVE_PREFIX;

  private static LZ4SafeDecompressor safeInstance() {
    LZ4SafeDecompressor safeInstance = SAFE_INSTANCE;
    if (safeInstance == null) {
      safeInstance = SAFE_INSTANCE = LZ4Factory.safeInstance().safeDecompressor();
    }
    return safeInstance;
  }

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
    if (prefixLen == 0) {
      // also works with an older native library
      return decompress(src, srcOff, srcLen, dest, destOff, maxDestLen);
    }
    if (!NO_NATIVE_PREFIX) {
      final int result;
      try {
        result = LZ4JNI.LZ4_decompress_safe_usingDict(src, null, srcOff, srcLen, dest, null, destOff, maxDestLen, prefixLen);
      } catch (UnsatisfiedLinkError e) {
        NO_NATIVE_PREFIX = true;
        return safeInstance().decompressWithPrefix(src, srcOff, srcLen, dest, destOff, maxDestLen, prefixLen);
      }
      if (result < 0) {
        throw new LZ4Exception(errorMessage(result));
      }
      return result;
    }
    return safeInstance().decompressWithPrefix(src, srcOff, srcLen, dest, destOff, maxDestLen, prefixLen);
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

    // dest is writable, so it has an array or is direct
    if ((prefixLen == 0 || !NO_NATIVE_PREFIX) && (dest.hasArray() || dest.isDirect())) {
      byte[] srcArr = null, destArr = null;
      ByteBuffer srcBuf = null, destBuf = null;
      int nativeSrcOff = srcOff, nativeDestOff = destOff;
      if (src.hasArray()) {
        srcArr = src.array();
        nativeSrcOff += src.arrayOffset();
      } else if (src.isDirect()) {
        srcBuf = src;
      } else {
        // a read-only heap buffer: decompress a copy with liblz4 too, which accepts some blocks that the Java
        // implementation rejects, so that the result doesn't depend on the kind of buffer
        srcArr = new byte[srcLen];
        final ByteBuffer srcDup = src.duplicate();
        srcDup.clear();
        srcDup.position(srcOff);
        srcDup.get(srcArr);
        nativeSrcOff = 0;
      }
      if (dest.hasArray()) {
        destArr = dest.array();
        nativeDestOff += dest.arrayOffset();
      } else {
        assert dest.isDirect();
        destBuf = dest;
      }

      final int result;
      try {
        // without a prefix, LZ4_decompress_safe also works with an older native library
        result = prefixLen == 0
            ? LZ4JNI.LZ4_decompress_safe(srcArr, srcBuf, nativeSrcOff, srcLen, destArr, destBuf, nativeDestOff, maxDestLen)
            : LZ4JNI.LZ4_decompress_safe_usingDict(srcArr, srcBuf, nativeSrcOff, srcLen, destArr, destBuf, nativeDestOff, maxDestLen, prefixLen);
      } catch (UnsatisfiedLinkError e) {
        NO_NATIVE_PREFIX = true;
        return safeInstance().decompressWithPrefix(src, srcOff, srcLen, dest, destOff, maxDestLen, prefixLen);
      }
      if (result < 0) {
        throw new LZ4Exception(errorMessage(result));
      }
      return result;
    } else {
      return safeInstance().decompressWithPrefix(src, srcOff, srcLen, dest, destOff, maxDestLen, prefixLen);
    }
  }

}
