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
package org.apache.tsfile.tools.benchmark;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encoding.selector.AutoEncodingSelector;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Compares three codec strategies on the same generated series: the static defaults (TS_2DIFF /
 * GORILLA / PLAIN plus LZ4), the AUTO write-path selector, and an oracle that trials every concrete
 * combination and keeps the smallest output. Byte counts come from the real write path
 * (ChunkWriterImpl page buffer, so encoding and compression are both accounted for); timings are
 * wall-clock medians over repeated runs of the same chunk.
 *
 * <p>Run from java/ with: mvn -pl tools exec:java -Dexec.mainClass=... or package and java -cp. CSV
 * lands on stdout; pass an output path to also persist it.
 */
public final class CodecBenchmark {

  private static final int POINTS = 50_000;
  private static final int WARMUP_RUNS = 1;
  private static final int MEASURED_RUNS = 5;
  private static final long SEED = 20261222L;

  private interface Series {
    /** Feeds point i (timestamp i, generated value) into the chunk writer. */
    void feed(ChunkWriterImpl chunkWriter, int i);
  }

  private record Case(
      String name,
      TSDataType dataType,
      TSEncoding defaultEncoding,
      Series series,
      Map<String, String> props) {

    Case {
      if (props == null) {
        props = java.util.Map.of();
      }
    }
  }

  public static void main(String[] args) throws IOException {
    List<Case> cases = buildCases();
    StringBuilder csv = new StringBuilder();
    csv.append("case,strategy,encoding,compression,bytes_per_point,encode_ms,decision_ms\n");

    for (Case c : cases) {
      System.err.println("== " + c.name() + " (" + c.dataType() + ") ==");
      // DEFAULT
      runOnce(
          c,
          new MeasurementSchema("m", c.dataType(), c.defaultEncoding(), CompressionType.LZ4),
          "default",
          csv);
      // AUTO
      runOnce(
          c,
          new MeasurementSchema("m", c.dataType(), TSEncoding.AUTO, CompressionType.AUTO),
          "auto",
          csv);
      // ORACLE: smallest real output across every concrete combination
      runOracle(c, csv);
    }

    System.out.println(csv);
    if (args.length > 0) {
      Files.writeString(Paths.get(args[0]), csv.toString());
      System.err.println("written to " + args[0]);
    }
  }

  private static void runOnce(Case c, MeasurementSchema schema, String strategy, StringBuilder csv)
      throws IOException {
    long[] byteCounts = new long[MEASURED_RUNS];
    long[] nanos = new long[MEASURED_RUNS];
    long decisionNanos = 0;
    TSEncoding onWire = schema.getEncodingType();
    CompressionType onWireCompression = schema.getCompressor();

    for (int run = 0; run < WARMUP_RUNS + MEASURED_RUNS; run++) {
      ChunkWriterImpl chunkWriter = new ChunkWriterImpl(schema);
      long start = System.nanoTime();
      for (int i = 0; i < POINTS; i++) {
        c.series().feed(chunkWriter, i);
      }
      chunkWriter.sealCurrentPage();
      long bytes = chunkWriter.getByteBuffer().limit();
      long elapsed = System.nanoTime() - start;
      if (run >= WARMUP_RUNS) {
        byteCounts[run - WARMUP_RUNS] = bytes;
        nanos[run - WARMUP_RUNS] = elapsed;
      }
      if (run == 0) {
        // report what actually lands on the wire, never the AUTO placeholder
        onWire =
            chunkWriter.getDecidedEncoding() != null
                ? chunkWriter.getDecidedEncoding()
                : schema.getEncodingType();
        onWireCompression = chunkWriter.getDecidedCompression();
      }
      if (schema.getEncodingType() == TSEncoding.AUTO) {
        // Decision cost surfaced through the public selector API on the same sample shape.
        decisionNanos = measureDecision(c);
      }
    }
    emitRow(
        c,
        strategy,
        onWire,
        onWireCompression,
        median(byteCounts),
        median(nanos),
        decisionNanos,
        csv);
  }

  private static void runOracle(Case c, StringBuilder csv) throws IOException {
    long bestBytes = Long.MAX_VALUE;
    TSEncoding bestEncoding = TSEncoding.PLAIN;
    CompressionType bestCompression = CompressionType.UNCOMPRESSED;
    long bestNanos = 0;
    for (TSEncoding encoding : AutoEncodingSelector.candidateEncodings(c.dataType())) {
      for (CompressionType compression : oracleCompressions()) {
        MeasurementSchema schema = new MeasurementSchema("m", c.dataType(), encoding, compression);
        ChunkWriterImpl chunkWriter = new ChunkWriterImpl(schema);
        long start = System.nanoTime();
        for (int i = 0; i < POINTS; i++) {
          c.series().feed(chunkWriter, i);
        }
        chunkWriter.sealCurrentPage();
        long elapsed = System.nanoTime() - start;
        long bytes = chunkWriter.getByteBuffer().limit();
        if (bytes < bestBytes) {
          bestBytes = bytes;
          bestEncoding = encoding;
          bestCompression = compression;
          bestNanos = elapsed;
        }
      }
    }
    emitRow(c, "oracle", bestEncoding, bestCompression, bestBytes, bestNanos, 0, csv);
  }

  private static List<CompressionType> oracleCompressions() {
    return Arrays.asList(
        CompressionType.UNCOMPRESSED,
        CompressionType.SNAPPY,
        CompressionType.GZIP,
        CompressionType.LZ4,
        CompressionType.ZSTD,
        CompressionType.LZMA2);
  }

  private static long measureDecision(Case c) {
    int sampleSize = TSFileDescriptor.getInstance().getConfig().getAutoSamplePointSize();
    long[] times = new long[sampleSize];
    Object values = newSampleValues(c.dataType(), sampleSize);
    for (int i = 0; i < sampleSize; i++) {
      times[i] = i;
      fillSample(c, values, i);
    }
    long start = System.nanoTime();
    AutoEncodingSelector.selectEncoding(c.dataType(), c.props(), times, values, sampleSize);
    long middle = System.nanoTime();
    byte[] body = new byte[4096];
    new Random(SEED).nextBytes(body);
    AutoEncodingSelector.selectCompression(body);
    return middle - start;
  }

  private static void fillSample(Case c, Object values, int i) {
    Random random = new Random(SEED + i);
    switch (c.dataType()) {
      case INT64:
        ((long[]) values)[i] = sampleLong(c.name(), i, random);
        break;
      case DOUBLE:
        ((double[]) values)[i] = sampleDouble(c.name(), i, random);
        break;
      default:
        ((Binary[]) values)[i] = new Binary(sampleText(c.name(), i), StandardCharsets.UTF_8);
        break;
    }
  }

  private static Object newSampleValues(TSDataType type, int size) {
    switch (type) {
      case INT64:
        return new long[size];
      case DOUBLE:
        return new double[size];
      default:
        return new Binary[size];
    }
  }

  private static long sampleLong(String name, int i, Random random) {
    switch (name) {
      case "int64_constant":
        return 42;
      case "int64_periodic":
        return Math.round(1000 + 500 * Math.sin(i / 100.0) + random.nextInt(3));
      case "int64_noise":
        return random.nextLong();
      case "int64_sawtooth":
        return i % 3600;
      case "int64_step":
        return (i / 5000) * 100L + random.nextInt(2);
      case "int64_ids":
        return 1_000_000L + i;
      default:
        return i;
    }
  }

  private static double sampleDouble(String name, int i, Random random) {
    switch (name) {
      case "double_constant":
        return 20.5;
      case "double_periodic":
        return 21.0 + 2.5 * Math.sin(i / 120.0) + random.nextGaussian() * 0.05;
      case "double_noise":
        return random.nextDouble();
      case "double_sawtooth":
        return (i % 1000) / 10.0;
      default:
        return 20.0 + (i / 5000) + random.nextGaussian() * 0.01;
    }
  }

  private static String sampleText(String name, int i) {
    if (name.equals("text_lowcard")) {
      String[] pool = {"running", "idle", "error", "degraded"};
      return pool[i % pool.length];
    }
    return "sensor-reading-batch-" + (i / 100) + "-payload-" + i;
  }

  private static List<Case> buildCases() {
    List<Case> cases = new ArrayList<>();
    cases.add(
        new Case(
            "int64_constant",
            TSDataType.INT64,
            TSEncoding.TS_2DIFF,
            (w, i) -> w.write(i, 42L),
            null));
    cases.add(
        new Case(
            "int64_periodic",
            TSDataType.INT64,
            TSEncoding.TS_2DIFF,
            (w, i) -> w.write(i, sampleLong("int64_periodic", i, new Random(SEED + i))),
            null));
    cases.add(
        new Case(
            "int64_noise",
            TSDataType.INT64,
            TSEncoding.TS_2DIFF,
            (w, i) -> w.write(i, sampleLong("int64_noise", i, new Random(SEED + i))),
            null));
    cases.add(
        new Case(
            "int64_sawtooth",
            TSDataType.INT64,
            TSEncoding.TS_2DIFF,
            (w, i) -> w.write(i, sampleLong("int64_sawtooth", i, new Random(SEED + i))),
            null));
    cases.add(
        new Case(
            "int64_step",
            TSDataType.INT64,
            TSEncoding.TS_2DIFF,
            (w, i) -> w.write(i, sampleLong("int64_step", i, new Random(SEED + i))),
            null));
    cases.add(
        new Case(
            "int64_ids",
            TSDataType.INT64,
            TSEncoding.TS_2DIFF,
            (w, i) -> w.write(i, sampleLong("int64_ids", i, new Random(SEED + i))),
            null));
    cases.add(
        new Case(
            "double_constant",
            TSDataType.DOUBLE,
            TSEncoding.GORILLA,
            (w, i) -> w.write(i, 20.5d),
            null));
    cases.add(
        new Case(
            "double_periodic",
            TSDataType.DOUBLE,
            TSEncoding.GORILLA,
            (w, i) -> w.write(i, sampleDouble("double_periodic", i, new Random(SEED + i))),
            null));
    cases.add(
        new Case(
            "double_noise",
            TSDataType.DOUBLE,
            TSEncoding.GORILLA,
            (w, i) -> w.write(i, sampleDouble("double_noise", i, new Random(SEED + i))),
            null));
    cases.add(
        new Case(
            "double_step",
            TSDataType.DOUBLE,
            TSEncoding.GORILLA,
            (w, i) -> w.write(i, sampleDouble("double_step", i, new Random(SEED + i))),
            null));
    cases.add(
        new Case(
            "text_lowcard",
            TSDataType.TEXT,
            TSEncoding.PLAIN,
            (w, i) -> w.write(i, new Binary(sampleText("text_lowcard", i), StandardCharsets.UTF_8)),
            null));
    cases.add(
        new Case(
            "text_sentence",
            TSDataType.TEXT,
            TSEncoding.PLAIN,
            (w, i) ->
                w.write(i, new Binary(sampleText("text_sentence", i), StandardCharsets.UTF_8)),
            null));
    return cases;
  }

  private static void emitRow(
      Case c,
      String strategy,
      TSEncoding encoding,
      CompressionType compression,
      long bytes,
      long nanos,
      long decisionNanos,
      StringBuilder csv) {
    double bytesPerPoint = (double) bytes / POINTS;
    double ms = nanos / 1_000_000.0;
    double decisionMs = decisionNanos / 1_000_000.0;
    csv.append(c.name())
        .append(',')
        .append(strategy)
        .append(',')
        .append(encoding)
        .append(',')
        .append(compression)
        .append(',')
        .append(String.format("%.4f", bytesPerPoint))
        .append(',')
        .append(String.format("%.3f", ms))
        .append(',')
        .append(String.format("%.3f", decisionMs))
        .append('\n');
  }

  private static long median(long[] values) {
    long[] copy = values.clone();
    Arrays.sort(copy);
    return copy[copy.length / 2];
  }
}
