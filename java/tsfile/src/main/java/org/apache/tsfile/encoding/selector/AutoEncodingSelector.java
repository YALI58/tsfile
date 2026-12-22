/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.tsfile.encoding.selector;

import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.TSEncodingBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Picks the best concrete {@link TSEncoding} and {@link CompressionType} for a chunk by trialing
 * candidates on a buffered sample of leading points. The decision is purely write-path state: the
 * selected ids are what land in the chunk header, so AUTO itself never reaches the file and readers
 * stay unchanged.
 *
 * <p>Encoder trials encode the buffered sample with an independent encoder instance per candidate
 * and keep the smallest output. A candidate that throws on the sample (e.g. a bit-packer hitting an
 * unsupported boundary) is skipped, falling back to the remaining candidates. Compression trials
 * compress the assembled page body — the same layout {@code PageWriter} produces, a var-int time
 * length followed by the encoded time column and the encoded value column — with every non-AUTO,
 * non-UNCOMPRESSED type, again keeping the smallest output, with UNCOMPRESSED as the baseline.
 */
public final class AutoEncodingSelector {

  private AutoEncodingSelector() {}

  /** Committed decision for one chunk: concrete ids plus a ready-to-use value encoder. */
  public static final class Decision {

    private final TSEncoding encoding;
    private final CompressionType compression;
    private final Encoder valueEncoder;

    Decision(TSEncoding encoding, CompressionType compression, Encoder valueEncoder) {
      this.encoding = encoding;
      this.compression = compression;
      this.valueEncoder = valueEncoder;
    }

    public TSEncoding getEncoding() {
      return encoding;
    }

    public CompressionType getCompression() {
      return compression;
    }

    public Encoder getValueEncoder() {
      return valueEncoder;
    }
  }

  /**
   * Trial every encoding supported for {@code dataType} on the sample and pick the smallest encoded
   * size.
   *
   * @param props measurement schema props forwarded to the encoding builders
   * @return the winning decision; never null as long as the sample is non-empty
   */
  public static Decision selectEncoding(
      TSDataType dataType, Map<String, String> props, long[] times, Object values, int count) {
    long bestSize = Long.MAX_VALUE;
    TSEncoding bestEncoding = TSEncoding.PLAIN;
    Encoder bestEncoder = null;
    for (TSEncoding candidate : candidateEncodings(dataType)) {
      Encoder encoder;
      try {
        TSEncodingBuilder builder = TSEncodingBuilder.getEncodingBuilder(candidate);
        builder.initFromProps(props);
        encoder = builder.getEncoder(dataType);
        long size = trialEncode(encoder, dataType, times, values, count);
        if (size < bestSize) {
          bestSize = size;
          bestEncoding = candidate;
          bestEncoder = encoder;
        }
      } catch (IOException | RuntimeException e) {
        // A candidate that cannot handle the sample shape is simply out of the race.
      }
    }
    return new Decision(bestEncoding, CompressionType.UNCOMPRESSED, bestEncoder);
  }

  /**
   * Trial every available compression type on an assembled page body and pick the smallest output.
   *
   * @param pageBody the uncompressed page body layout produced by {@code PageWriter}
   * @return the winning compression type, UNCOMPRESSED when nothing beats the raw size
   */
  public static CompressionType selectCompression(byte[] pageBody) {
    long bestSize = pageBody.length;
    CompressionType best = CompressionType.UNCOMPRESSED;
    for (CompressionType candidate : candidateCompressions()) {
      try {
        ICompressor compressor = ICompressor.getCompressor(candidate);
        byte[] compressed = compressor.compress(pageBody, 0, pageBody.length);
        if (compressed.length < bestSize) {
          bestSize = compressed.length;
          best = candidate;
        }
      } catch (IOException | RuntimeException e) {
        // A compression backend unavailable in this deployment is out of the race.
      }
    }
    return best;
  }

  /**
   * Encodings the format defines for {@code dataType}, order stable for reproducibility. Two
   * exclusions keep the selector lossless by construction: CAMEL truncates decimals, and on
   * floating-point types RLE and TS_2DIFF quantize values to float precision (21.627 becomes 21.63)
   * — both must never masquerade as an encoding optimization.
   */
  public static List<TSEncoding> candidateEncodings(TSDataType dataType) {
    List<TSEncoding> candidates =
        new ArrayList<>(TSEncoding.TYPE_SUPPORTED_ENCODINGS.get(dataType));
    candidates.remove(TSEncoding.CAMEL);
    if (dataType == TSDataType.FLOAT || dataType == TSDataType.DOUBLE) {
      candidates.remove(TSEncoding.RLE);
      candidates.remove(TSEncoding.TS_2DIFF);
    }
    candidates.sort(Comparator.naturalOrder());
    return candidates;
  }

  /** All concrete compression types, i.e. everything except the placeholders. */
  public static List<CompressionType> candidateCompressions() {
    return Arrays.asList(
        CompressionType.SNAPPY,
        CompressionType.GZIP,
        CompressionType.LZ4,
        CompressionType.ZSTD,
        CompressionType.LZMA2);
  }

  /**
   * Encodes the sample with {@code encoder} and returns the output size, using the same var-int
   * framing PageWriter applies around the value column.
   */
  private static long trialEncode(
      Encoder encoder, TSDataType dataType, long[] times, Object values, int count)
      throws IOException {
    PublicBAOS out = new PublicBAOS();
    for (int i = 0; i < count; i++) {
      switch (dataType) {
        case BOOLEAN:
          encoder.encode(((boolean[]) values)[i], out);
          break;
        case INT32:
        case DATE:
          encoder.encode(((int[]) values)[i], out);
          break;
        case INT64:
        case TIMESTAMP:
          encoder.encode(((long[]) values)[i], out);
          break;
        case FLOAT:
          encoder.encode(((float[]) values)[i], out);
          break;
        case DOUBLE:
          encoder.encode(((double[]) values)[i], out);
          break;
        case TEXT:
        case STRING:
        case BLOB:
        case OBJECT:
          encoder.encode(((Binary[]) values)[i], out);
          break;
        default:
          throw new IOException("Unsupported data type for auto encoding: " + dataType);
      }
    }
    encoder.flush(out);
    return out.size();
  }

  /**
   * Assembles the uncompressed page body for compression trials: var-int time length, encoded time
   * column, encoded value column — byte-for-byte the layout PageWriter flushes.
   */
  public static byte[] assemblePageBody(PublicBAOS timeOut, PublicBAOS valueOut)
      throws IOException {
    int size = timeOut.size() + valueOut.size() + 4;
    ByteBuffer buffer = ByteBuffer.allocate(size);
    ReadWriteForEncodingUtils.writeUnsignedVarInt(timeOut.size(), buffer);
    buffer.put(timeOut.getBuf(), 0, timeOut.size());
    buffer.put(valueOut.getBuf(), 0, valueOut.size());
    buffer.flip();
    byte[] body = new byte[buffer.remaining()];
    buffer.get(body);
    return body;
  }
}
