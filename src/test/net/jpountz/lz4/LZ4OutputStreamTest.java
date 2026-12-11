package net.jpountz.lz4;

/*
 * Copyright 2026 Dominik Opwis and the lz4-java contributors.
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

import net.jpountz.lz4.LZ4FrameOutputStream.BLOCKSIZE;
import net.jpountz.lz4.LZ4FrameOutputStream.FLG;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class LZ4OutputStreamTest {

  enum Format {
    FRAME {
      @Override
      OutputStream open(OutputStream out) throws IOException {
        return new LZ4FrameOutputStream(out, BLOCKSIZE.SIZE_64KB);
      }
    },
    BLOCK {
      @Override
      OutputStream open(OutputStream out) {
        return new LZ4BlockOutputStream(out);
      }
    };

    abstract OutputStream open(OutputStream out) throws IOException;
  }

  /** Records what was written, throws the given exceptions, if any, and counts calls. */
  private static final class FailingOutputStream extends OutputStream {
    final ByteArrayOutputStream written = new ByteArrayOutputStream();
    Throwable writeFailure;
    Throwable flushFailure;
    /** The number of {@link #flush()} calls that succeed before {@link #flushFailure} is thrown. */
    int flushesBeforeFailure;
    Throwable closeFailure;
    int failedWrites;
    int flushes;
    int closes;
    int flushedSize;

    @Override
    public void write(int b) throws IOException {
      if (writeFailure != null) {
        failedWrites++;
      }
      throwIfNotNull(writeFailure);
      written.write(b);
    }

    @Override
    public void flush() throws IOException {
      if (flushes++ >= flushesBeforeFailure) {
        throwIfNotNull(flushFailure);
      }
      flushedSize = written.size();
    }

    @Override
    public void close() throws IOException {
      closes++;
      throwIfNotNull(closeFailure);
    }

    private static void throwIfNotNull(Throwable t) throws IOException {
      if (t instanceof IOException) {
        throw (IOException) t;
      } else if (t != null) {
        throw (Error) t;
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  public void testFailedCloseClosesUnderlyingStream(Format format) throws IOException {
    for (Throwable closeFailure : new Throwable[] {new IOException("close"), new Error("close")}) {
      for (Throwable failure : new Throwable[] {new IOException("write"), new Error("write")}) {
        final FailingOutputStream out = new FailingOutputStream();
        final OutputStream os = format.open(out);
        os.write(1);
        out.writeFailure = failure;
        out.closeFailure = closeFailure;

        assertSame(failure, assertThrows(Throwable.class, os::close));
        assertArrayEquals(new Throwable[] {closeFailure}, failure.getSuppressed());
        assertEquals(1, out.closes);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  public void testFailedFlushClosesUnderlyingStream(Format format) throws IOException {
    final FailingOutputStream out = new FailingOutputStream();
    final OutputStream os = format.open(out);
    out.flushFailure = new Error("flush");

    assertSame(out.flushFailure, assertThrows(Error.class, os::close));
    assertEquals(1, out.closes);
  }

  /** The frame stream flushes twice in close(), and only the flush after the end mark fails here. */
  @Test
  public void testFailedFinalFlushClosesUnderlyingStream() throws IOException {
    final FailingOutputStream out = new FailingOutputStream();
    final OutputStream os = Format.FRAME.open(out);
    os.write(1);
    out.flushFailure = new IOException("flush");
    out.flushesBeforeFailure = 1;

    assertSame(out.flushFailure, assertThrows(IOException.class, os::close));
    assertEquals(2, out.flushes);
    assertEquals(1, out.closes);
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  public void testUnderlyingCloseFailureIsThrown(Format format) throws IOException {
    final FailingOutputStream out = new FailingOutputStream();
    final OutputStream os = format.open(out);
    os.write(1);
    out.closeFailure = new IOException("close");

    assertSame(out.closeFailure, assertThrows(IOException.class, os::close));
    assertEquals(out.written.size(), out.flushedSize);
    assertEquals(1, out.closes);
  }

  @Test
  public void testCloseAfterFinishClosesUnderlyingStream() throws IOException {
    final FailingOutputStream out = new FailingOutputStream();
    final LZ4BlockOutputStream os = new LZ4BlockOutputStream(out);
    os.write(1);
    os.finish();
    assertEquals(0, out.closes);
    final int finishedSize = out.written.size();

    os.close();
    assertEquals(finishedSize, out.written.size());
    assertEquals(1, out.closes);
  }

  /** A subclass may do more in flush(), so it has to see the flush that follows the end mark. */
  @Test
  public void testCloseFlushesThroughOverriddenFlush() throws IOException {
    final FailingOutputStream sink = new FailingOutputStream(); // not "out", which is a field of the subclass
    final int[] sizeAtLastFlush = new int[1];
    final OutputStream os = new LZ4FrameOutputStream(sink, BLOCKSIZE.SIZE_64KB) {
      @Override
      public void flush() throws IOException {
        super.flush();
        sizeAtLastFlush[0] = sink.written.size();
      }
    };
    os.write(1);
    os.close();
    assertEquals(sink.written.size(), sizeAtLastFlush[0]);
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  public void testFailedCloseIsNotRetried(Format format) throws IOException {
    final FailingOutputStream out = new FailingOutputStream();
    final OutputStream os = format.open(out);
    os.write(1);
    out.writeFailure = new IOException("write");
    assertThrows(IOException.class, os::close);
    final int failedWrites = out.failedWrites;

    os.close();
    assertEquals(failedWrites, out.failedWrites);
    assertEquals(1, out.closes);
    // an IOException, which callers of write() expect, with the failure of close() as its cause
    assertSame(out.writeFailure, assertThrows(IOException.class, () -> os.write(1)).getCause());
    assertSame(out.writeFailure, assertThrows(IOException.class, () -> os.write(new byte[2], 0, 2)).getCause());
    assertEquals(failedWrites, out.failedWrites);
  }

  /**
   * Up to Java 8, a BufferedOutputStream that is closed again writes the bytes it could not write the first time. The
   * exception of that write must be one that code like closeQuietly catches.
   */
  @ParameterizedTest
  @EnumSource(Format.class)
  public void testWrapperWritesAgainAfterFailedClose(Format format) throws IOException {
    final FailingOutputStream out = new FailingOutputStream();
    final OutputStream lz4 = format.open(out);
    final OutputStream os = new BufferedOutputStream(lz4, 16);
    os.write(new byte[8]);
    out.writeFailure = new IOException("write");
    assertSame(out.writeFailure, assertThrows(IOException.class, lz4::close));

    assertSame(out.writeFailure, assertThrows(IOException.class, os::flush).getCause());
    assertEquals(1, out.closes);
  }

  /** Streams may rethrow the exception of an earlier failure, and an exception must not suppress itself. */
  @ParameterizedTest
  @EnumSource(Format.class)
  public void testSameExceptionOnWriteAndClose(Format format) throws IOException {
    final FailingOutputStream out = new FailingOutputStream();
    final OutputStream os = format.open(out);
    os.write(1);
    out.closeFailure = new IOException("failed");
    out.writeFailure = out.closeFailure;

    assertSame(out.closeFailure, assertThrows(IOException.class, os::close));
    assertEquals(1, out.closes);
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  public void testDoubleCloseClosesUnderlyingStreamOnce(Format format) throws IOException {
    final FailingOutputStream out = new FailingOutputStream();
    final OutputStream os = format.open(out);
    os.close();
    assertEquals(out.written.size(), out.flushedSize);
    out.flushFailure = new IOException("flush");
    os.close();
    assertEquals(1, out.closes);
    assertThrows(IllegalStateException.class, () -> os.write(1));
  }

  private static OutputStream frameWithKnownSize(OutputStream out, long knownSize) throws IOException {
    return new LZ4FrameOutputStream(out, BLOCKSIZE.SIZE_64KB, knownSize, FLG.Bits.BLOCK_INDEPENDENCE,
        FLG.Bits.CONTENT_SIZE);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 9, 11, (1 << 16) + 10})
  public void testCloseRejectsKnownSizeMismatch(int size) throws IOException {
    final FailingOutputStream out = new FailingOutputStream();
    final OutputStream os = frameWithKnownSize(out, 10);
    os.write(new byte[size]);
    os.flush();
    final int writtenBeforeClose = out.written.size();

    assertThrows(IOException.class, os::close);
    assertEquals(writtenBeforeClose, out.written.size(), "the frame must not be ended");
    assertEquals(1, out.closes);
  }

  /** The lz4 CLI decodes such frames, so writing them must keep working. */
  @Test
  public void testKnownSizeZeroIsNotChecked() throws IOException {
    final OutputStream os = frameWithKnownSize(new ByteArrayOutputStream(), 0);
    os.write(new byte[5]);
    os.close();
  }

  @Test
  public void testKnownSizeIsNotCheckedWithoutContentSize() throws IOException {
    final OutputStream os = new LZ4FrameOutputStream(new ByteArrayOutputStream(), BLOCKSIZE.SIZE_64KB, 10,
        FLG.Bits.BLOCK_INDEPENDENCE);
    os.write(new byte[5]);
    os.close();
  }

  @Test
  public void testKnownSizeAcrossBlocksAndFlushes() throws IOException {
    final byte[] data = new byte[(1 << 16) + 10];
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (OutputStream os = frameWithKnownSize(out, data.length)) {
      os.write(data, 0, 5);
      os.flush();
      os.write(data, 5, data.length - 5);
    }
    assertArrayEquals(data, new LZ4FrameInputStream(new ByteArrayInputStream(out.toByteArray())).readAllBytes());
  }
}
