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

#define LZ4_STATIC_LINKING_ONLY // exposes LZ4_compress_fast_extState_fastReset
#include "lz4.h"
#define LZ4_HC_STATIC_LINKING_ONLY // exposes LZ4_compress_HC_extStateHC_fastReset
#include "lz4hc.h"
#include <jni.h>
#include <stdlib.h>

static jclass OutOfMemoryError;
static jclass IllegalArgumentException;
static jclass IllegalStateException;

static int init_class_ref(JNIEnv *env, jclass *target, const char *className) {
  jclass localClass = (*env)->FindClass(env, className);
  if (localClass == NULL) {
    return 0;
  }

  *target = (jclass) (*env)->NewGlobalRef(env, localClass);
  (*env)->DeleteLocalRef(env, localClass);
  return *target != NULL;
}

/*
 * Class:     net_jpountz_lz4_LZ4
 * Method:    init
 * Signature: ()V
 */
JNIEXPORT void JNICALL Java_net_jpountz_lz4_LZ4JNI_init
  (JNIEnv *env, jclass cls) {
  if (!init_class_ref(env, &OutOfMemoryError, "java/lang/OutOfMemoryError")) {
    return;
  }
  if (!init_class_ref(env, &IllegalArgumentException, "java/lang/IllegalArgumentException")) {
    return;
  }
  if (!init_class_ref(env, &IllegalStateException, "java/lang/IllegalStateException")) {
    return;
  }
}

static void throw_OOM(JNIEnv *env) {
  (*env)->ThrowNew(env, OutOfMemoryError, "Out of memory");
}

static void throw_IAE(JNIEnv *env, const char* msg) {
  (*env)->ThrowNew(env, IllegalArgumentException, msg);
}

static void throw_ISE(JNIEnv *env, const char* msg) {
  (*env)->ThrowNew(env, IllegalStateException, msg);
}

/**
 * Validates that offset and length are non-negative and don't overflow.
 * Returns 1 if valid, 0 otherwise (and throws exception).
 */
static int validate_range(JNIEnv *env, jint off, jint len) {
  if (off < 0) {
    throw_IAE(env, "Offset must be non-negative");
    return 0;
  }

  if (len < 0) {
    throw_IAE(env, "Length must be non-negative");
    return 0;
  }

  // Check for integer overflow: off + len
  if (len > 0 && off > INT32_MAX - len) {
    throw_IAE(env, "Offset + length would overflow");
    return 0;
  }

  return 1;
}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_compress_limitedOutput
 * Signature: ([BLjava/nio/ByteBuffer;II[BLjava/nio/ByteBuffer;II)I
 *
 * Though LZ4_compress_limitedOutput is no longer called as it was deprecated,
 * keep the method name of LZ4_compress_limitedOutput for backward compatibility,
 * so that the old JNI bindings in src/resources can still be used.
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1compress_1limitedOutput
  (JNIEnv *env, jclass cls, jbyteArray srcArray, jobject srcBuffer, jint srcOff, jint srcLen, jbyteArray destArray, jobject destBuffer, jint destOff, jint maxDestLen) {

  char* in;
  char* out;
  jint compressed;

  if (srcArray != NULL) {
    in = (char*) (*env)->GetPrimitiveArrayCritical(env, srcArray, 0);
  } else {
    in = (char*) (*env)->GetDirectBufferAddress(env, srcBuffer);
  }

  if (in == NULL) {
    throw_OOM(env);
    return 0;
  }

  if (destArray != NULL) {
    out = (char*) (*env)->GetPrimitiveArrayCritical(env, destArray, 0);
  } else {
    out = (char*) (*env)->GetDirectBufferAddress(env, destBuffer);
  }

  if (out == NULL) {
    if (srcArray != NULL) {
      (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
    }
    throw_OOM(env);
    return 0;
  }

  compressed = LZ4_compress_default(in + srcOff, out + destOff, srcLen, maxDestLen);

  if (srcArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
  }
  if (destArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, destArray, out, 0);
  }

  return compressed;

}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_compressHC
 * Signature: ([BLjava/nio/ByteBuffer;II[BLjava/nio/ByteBuffer;III)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1compressHC
  (JNIEnv *env, jclass cls, jbyteArray srcArray, jobject srcBuffer, jint srcOff, jint srcLen, jbyteArray destArray, jobject destBuffer, jint destOff, jint maxDestLen, jint compressionLevel) {

  char* in;
  char* out;
  jint compressed;
  
  if (srcArray != NULL) {
    in = (char*) (*env)->GetPrimitiveArrayCritical(env, srcArray, 0);
  } else {
    in = (char*) (*env)->GetDirectBufferAddress(env, srcBuffer);
  }

  if (in == NULL) {
    throw_OOM(env);
    return 0;
  } 

  if (destArray != NULL) {
    out = (char*) (*env)->GetPrimitiveArrayCritical(env, destArray, 0);
  } else {
    out = (char*) (*env)->GetDirectBufferAddress(env, destBuffer);
  }

  if (out == NULL) {
    if (srcArray != NULL) {
      (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
    }
    throw_OOM(env);
    return 0;
  }

  compressed = LZ4_compress_HC(in + srcOff, out + destOff, srcLen, maxDestLen, compressionLevel);

  if (srcArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
  }
  if (destArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, destArray, out, 0);
  }

  return compressed;

}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_compress_fast_continue
 * Signature: ([BLjava/nio/ByteBuffer;II[BLjava/nio/ByteBuffer;IIII)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1compress_1fast_1continue
  (JNIEnv *env, jclass cls, jbyteArray srcArray, jobject srcBuffer, jint srcOff, jint srcLen, jbyteArray destArray, jobject destBuffer, jint destOff, jint maxDestLen, jint prefixLen, jint acceleration) {

  char* in;
  char* out;
  jint compressed;
  // on the stack, as in LZ4_compress_fast
  LZ4_stream_t stream;

  if (srcArray != NULL) {
    in = (char*) (*env)->GetPrimitiveArrayCritical(env, srcArray, 0);
  } else {
    in = (char*) (*env)->GetDirectBufferAddress(env, srcBuffer);
  }

  if (in == NULL) {
    throw_OOM(env);
    return 0;
  }

  if (destArray != NULL) {
    out = (char*) (*env)->GetPrimitiveArrayCritical(env, destArray, 0);
  } else {
    out = (char*) (*env)->GetDirectBufferAddress(env, destBuffer);
  }

  if (out == NULL) {
    if (srcArray != NULL) {
      (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
    }
    throw_OOM(env);
    return 0;
  }

  // The dictionary immediately precedes the input, so liblz4 uses it in place as a prefix
  LZ4_initStream(&stream, sizeof(stream));
  LZ4_loadDict(&stream, in + srcOff - prefixLen, prefixLen);
  compressed = LZ4_compress_fast_continue(&stream, in + srcOff, out + destOff, srcLen, maxDestLen, acceleration);

  if (srcArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
  }
  if (destArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, destArray, out, 0);
  }

  return compressed;

}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_compress_HC_continue
 * Signature: ([BLjava/nio/ByteBuffer;II[BLjava/nio/ByteBuffer;IIII)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1compress_1HC_1continue
  (JNIEnv *env, jclass cls, jbyteArray srcArray, jobject srcBuffer, jint srcOff, jint srcLen, jbyteArray destArray, jobject destBuffer, jint destOff, jint maxDestLen, jint prefixLen, jint compressionLevel) {

  char* in;
  char* out;
  jint compressed;
  // on the heap, as in LZ4_compress_HC: the state is too large for the stack
  LZ4_streamHC_t* stream = LZ4_createStreamHC();

  if (stream == NULL) {
    throw_OOM(env);
    return 0;
  }

  if (srcArray != NULL) {
    in = (char*) (*env)->GetPrimitiveArrayCritical(env, srcArray, 0);
  } else {
    in = (char*) (*env)->GetDirectBufferAddress(env, srcBuffer);
  }

  if (in == NULL) {
    LZ4_freeStreamHC(stream);
    throw_OOM(env);
    return 0;
  }

  if (destArray != NULL) {
    out = (char*) (*env)->GetPrimitiveArrayCritical(env, destArray, 0);
  } else {
    out = (char*) (*env)->GetDirectBufferAddress(env, destBuffer);
  }

  if (out == NULL) {
    if (srcArray != NULL) {
      (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
    }
    LZ4_freeStreamHC(stream);
    throw_OOM(env);
    return 0;
  }

  // The dictionary immediately precedes the input, so liblz4 uses it in place as a prefix
  LZ4_setCompressionLevel(stream, compressionLevel);
  LZ4_loadDictHC(stream, in + srcOff - prefixLen, prefixLen);
  compressed = LZ4_compress_HC_continue(stream, in + srcOff, out + destOff, srcLen, maxDestLen);

  if (srcArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
  }
  if (destArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, destArray, out, 0);
  }
  LZ4_freeStreamHC(stream);

  return compressed;

}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_decompress_fast
 * Signature: ([BLjava/nio/ByteBuffer;I[BLjava/nio/ByteBuffer;II)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1decompress_1fast
  (JNIEnv *env, jclass cls, jbyteArray srcArray, jobject srcBuffer, jint srcOff, jbyteArray destArray, jobject destBuffer, jint destOff, jint destLen) {

  char* in;
  char* out;
  jint compressed;
  
  if (srcArray != NULL) {
    in = (char*) (*env)->GetPrimitiveArrayCritical(env, srcArray, 0);
  } else {
    in = (char*) (*env)->GetDirectBufferAddress(env, srcBuffer);
  } 
  
  if (in == NULL) {
    throw_OOM(env);
    return 0;
  } 
    
  if (destArray != NULL) {
    out = (char*) (*env)->GetPrimitiveArrayCritical(env, destArray, 0);
  } else {
    out = (char*) (*env)->GetDirectBufferAddress(env, destBuffer);
  } 
  
  if (out == NULL) {
    if (srcArray != NULL) {
      (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
    }
    throw_OOM(env);
    return 0;
  }

  compressed = LZ4_decompress_fast(in + srcOff, out + destOff, destLen);

  if (srcArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
  }
  if (destArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, destArray, out, 0);
  }

  return compressed;

}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_decompress_safe
 * Signature: ([BLjava/nio/ByteBuffer;II[BLjava/nio/ByteBuffer;II)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1decompress_1safe
  (JNIEnv *env, jclass cls, jbyteArray srcArray, jobject srcBuffer, jint srcOff, jint srcLen, jbyteArray destArray, jobject destBuffer, jint destOff, jint maxDestLen) {

  char* in;
  char* out;
  jint decompressed;

  if (srcArray != NULL) {
    in = (char*) (*env)->GetPrimitiveArrayCritical(env, srcArray, 0);
  } else {
    in = (char*) (*env)->GetDirectBufferAddress(env, srcBuffer);
  } 
  
  if (in == NULL) {
    throw_OOM(env);
    return 0;
  } 
    
  if (destArray != NULL) {
    out = (char*) (*env)->GetPrimitiveArrayCritical(env, destArray, 0);
  } else {
    out = (char*) (*env)->GetDirectBufferAddress(env, destBuffer);
  } 
  
  if (out == NULL) {
    if (srcArray != NULL) {
      (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
    }
    throw_OOM(env);
    return 0;
  }

  decompressed = LZ4_decompress_safe(in + srcOff, out + destOff, srcLen, maxDestLen);

  if (srcArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
  }
  if (destArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, destArray, out, 0);
  }

  return decompressed;

}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_decompress_safe_usingDict
 * Signature: ([BLjava/nio/ByteBuffer;II[BLjava/nio/ByteBuffer;III)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1decompress_1safe_1usingDict
  (JNIEnv *env, jclass cls, jbyteArray srcArray, jobject srcBuffer, jint srcOff, jint srcLen, jbyteArray destArray, jobject destBuffer, jint destOff, jint maxDestLen, jint dictLen) {

  char* in;
  char* out;
  jint decompressed;

  if (srcArray != NULL) {
    in = (char*) (*env)->GetPrimitiveArrayCritical(env, srcArray, 0);
  } else {
    in = (char*) (*env)->GetDirectBufferAddress(env, srcBuffer);
  }

  if (in == NULL) {
    throw_OOM(env);
    return 0;
  }

  if (destArray != NULL) {
    out = (char*) (*env)->GetPrimitiveArrayCritical(env, destArray, 0);
  } else {
    out = (char*) (*env)->GetDirectBufferAddress(env, destBuffer);
  }

  if (out == NULL) {
    if (srcArray != NULL) {
      (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
    }
    throw_OOM(env);
    return 0;
  }

  // The dictionary immediately precedes the output, so liblz4 uses it in place as a prefix
  decompressed = LZ4_decompress_safe_usingDict(in + srcOff, out + destOff, srcLen, maxDestLen, out + destOff - dictLen, dictLen);

  if (srcArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
  }
  if (destArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, destArray, out, 0);
  }

  return decompressed;

}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_compressBound
 * Signature: (I)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1compressBound
  (JNIEnv *env, jclass cls, jint len) {

  return LZ4_compressBound(len);

}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_createStream
 * Signature: ()J
 */
JNIEXPORT jlong JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1createStream
  (JNIEnv *env, jclass cls) {

  LZ4_stream_t* stream = LZ4_createStream();
  return (jlong)(intptr_t)stream;
}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_freeStream
 * Signature: (J)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1freeStream
  (JNIEnv *env, jclass cls, jlong streamPtr) {

  if (streamPtr == 0) {
    return 0;
  }

  LZ4_stream_t* stream = (LZ4_stream_t*)(intptr_t)streamPtr;
  return LZ4_freeStream(stream);
}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_compress_fast_extState_fastReset
 * Signature: (J[BLjava/nio/ByteBuffer;II[BLjava/nio/ByteBuffer;III)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1compress_1fast_1extState_1fastReset
  (JNIEnv *env, jclass cls, jlong statePtr,
  jbyteArray srcArray, jobject srcBuffer, jint srcOff, jint srcLen,
  jbyteArray destArray, jobject destBuffer, jint destOff, jint maxDestLen, jint acceleration) {

  if (statePtr == 0) {
    throw_ISE(env, "Compressor state has been freed");
    return 0;
  }

  if (!validate_range(env, srcOff, srcLen) || !validate_range(env, destOff, maxDestLen)) {
    return 0;
  }

  void* state = (void*)(intptr_t)statePtr;
  char* in;
  char* out;
  jint compressed;

  if (srcArray != NULL) {
    in = (char*) (*env)->GetPrimitiveArrayCritical(env, srcArray, 0);
  } else {
    in = (char*) (*env)->GetDirectBufferAddress(env, srcBuffer);
  }

  if (in == NULL) {
    throw_OOM(env);
    return 0;
  }

  if (destArray != NULL) {
    out = (char*) (*env)->GetPrimitiveArrayCritical(env, destArray, 0);
  } else {
    out = (char*) (*env)->GetDirectBufferAddress(env, destBuffer);
  }

  if (out == NULL) {
    if (srcArray != NULL) {
      (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
    }
    throw_OOM(env);
    return 0;
  }

  compressed = LZ4_compress_fast_extState_fastReset(state, in + srcOff, out + destOff, srcLen, maxDestLen, acceleration);

  if (srcArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
  }
  if (destArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, destArray, out, 0);
  }

  return compressed;
}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_createStreamHC
 * Signature: ()J
 */
JNIEXPORT jlong JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1createStreamHC
  (JNIEnv *env, jclass cls) {

  LZ4_streamHC_t* stream = LZ4_createStreamHC();
  return (jlong)(intptr_t)stream;
}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_freeStreamHC
 * Signature: (J)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1freeStreamHC
  (JNIEnv *env, jclass cls, jlong streamPtr) {

  if (streamPtr == 0) {
    return 0;
  }

  LZ4_streamHC_t* stream = (LZ4_streamHC_t*)(intptr_t)streamPtr;
  return LZ4_freeStreamHC(stream);
}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_compress_HC_extStateHC_fastReset
 * Signature: (J[BLjava/nio/ByteBuffer;II[BLjava/nio/ByteBuffer;III)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1compress_1HC_1extStateHC_1fastReset
  (JNIEnv *env, jclass cls, jlong statePtr,
  jbyteArray srcArray, jobject srcBuffer, jint srcOff, jint srcLen,
  jbyteArray destArray, jobject destBuffer, jint destOff, jint maxDestLen, jint compressionLevel) {

  if (statePtr == 0) {
    throw_ISE(env, "Compressor state has been freed");
    return 0;
  }

  if (!validate_range(env, srcOff, srcLen) || !validate_range(env, destOff, maxDestLen)) {
    return 0;
  }

  void* state = (void*)(intptr_t)statePtr;
  char* in;
  char* out;
  jint compressed;

  if (srcArray != NULL) {
    in = (char*) (*env)->GetPrimitiveArrayCritical(env, srcArray, 0);
  } else {
    in = (char*) (*env)->GetDirectBufferAddress(env, srcBuffer);
  }

  if (in == NULL) {
    throw_OOM(env);
    return 0;
  }

  if (destArray != NULL) {
    out = (char*) (*env)->GetPrimitiveArrayCritical(env, destArray, 0);
  } else {
    out = (char*) (*env)->GetDirectBufferAddress(env, destBuffer);
  }

  if (out == NULL) {
    if (srcArray != NULL) {
      (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
    }
    throw_OOM(env);
    return 0;
  }

  compressed = LZ4_compress_HC_extStateHC_fastReset(state, in + srcOff, out + destOff, srcLen, maxDestLen, compressionLevel);

  if (srcArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, srcArray, in, 0);
  }
  if (destArray != NULL) {
    (*env)->ReleasePrimitiveArrayCritical(env, destArray, out, 0);
  }

  return compressed;
}

/*
 * The state of LZ4JNILinkedCompressor: a liblz4 stream, and the window that holds the blocks, as in liblz4's frame
 * compression. Each block is copied to the window after the previous ones, so that liblz4 compresses it with them as
 * prefix. When it doesn't fit, LZ4_saveDict moves the last 64 KiB to the start of the window.
 */
#define LINKED_HISTORY (64 << 10)

typedef struct {
  LZ4_stream_t* fast; // either fast
  LZ4_streamHC_t* hc; // or hc is set
  int acceleration;
  int maxBlockSize;
  char* window; // maxBlockSize + LINKED_HISTORY bytes
  int end; // end of the data in the window
} linked_state;

static void free_linked(linked_state* state) {
  LZ4_freeStream(state->fast);
  LZ4_freeStreamHC(state->hc);
  free(state->window);
  free(state);
}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_createLinked
 * Signature: (ZII)J
 */
JNIEXPORT jlong JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1createLinked
  (JNIEnv *env, jclass cls, jboolean hc, jint level, jint maxBlockSize) {

  linked_state* state;

  if (maxBlockSize < 0 || maxBlockSize > INT32_MAX - LINKED_HISTORY) {
    throw_IAE(env, "Invalid maximum block size");
    return 0;
  }
  state = (linked_state*) calloc(1, sizeof(linked_state));
  if (state == NULL) {
    return 0;
  }
  state->maxBlockSize = maxBlockSize;
  state->window = (char*) malloc((size_t) maxBlockSize + LINKED_HISTORY);
  if (hc) {
    state->hc = LZ4_createStreamHC();
    if (state->hc != NULL) {
      LZ4_setCompressionLevel(state->hc, level);
    }
  } else {
    state->fast = LZ4_createStream();
    state->acceleration = level;
  }
  if (state->window == NULL || (state->fast == NULL && state->hc == NULL)) {
    free_linked(state);
    return 0;
  }
  return (jlong)(intptr_t)state;
}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_compressLinked
 * Signature: (J[BII[BII)I
 */
JNIEXPORT jint JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1compressLinked
  (JNIEnv *env, jclass cls, jlong statePtr, jbyteArray srcArray, jint srcOff, jint srcLen, jbyteArray destArray, jint destOff, jint maxDestLen) {

  linked_state* state = (linked_state*)(intptr_t)statePtr;
  char* block;
  char* out;
  jint compressed;

  if (state == NULL) {
    throw_ISE(env, "Linked compressor has been closed");
    return 0;
  }
  if (!validate_range(env, srcOff, srcLen) || !validate_range(env, destOff, maxDestLen)) {
    return 0;
  }
  if (srcLen > state->maxBlockSize) {
    throw_IAE(env, "Block larger than the maximum block size");
    return 0;
  }

  if (srcLen > state->maxBlockSize + LINKED_HISTORY - state->end) {
    state->end = state->hc != NULL
        ? LZ4_saveDictHC(state->hc, state->window, LINKED_HISTORY)
        : LZ4_saveDict(state->fast, state->window, LINKED_HISTORY);
  }
  block = state->window + state->end;
  // throws ArrayIndexOutOfBoundsException if the range is out of bounds
  (*env)->GetByteArrayRegion(env, srcArray, srcOff, srcLen, (jbyte*) block);
  if ((*env)->ExceptionCheck(env)) {
    return 0;
  }

  out = (char*) (*env)->GetPrimitiveArrayCritical(env, destArray, 0);
  if (out == NULL) {
    throw_OOM(env);
    return 0;
  }
  compressed = state->hc != NULL
      ? LZ4_compress_HC_continue(state->hc, block, out + destOff, srcLen, maxDestLen)
      : LZ4_compress_fast_continue(state->fast, block, out + destOff, srcLen, maxDestLen, state->acceleration);
  (*env)->ReleasePrimitiveArrayCritical(env, destArray, out, 0);

  state->end += srcLen;
  return compressed;
}

/*
 * Class:     net_jpountz_lz4_LZ4JNI
 * Method:    LZ4_freeLinked
 * Signature: (J)V
 */
JNIEXPORT void JNICALL Java_net_jpountz_lz4_LZ4JNI_LZ4_1freeLinked
  (JNIEnv *env, jclass cls, jlong statePtr) {

  if (statePtr != 0) {
    free_linked((linked_state*)(intptr_t)statePtr);
  }
}
