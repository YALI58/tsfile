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
package org.apache.tsfile.write.chunk;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

/** End-to-end checks that AUTO never reaches the file and the committed choice round-trips. */
public class AutoChunkWriterTest {

  private static final String DEVICE = "root.auto.d1";
  private static final String MEASUREMENT = "s1";

  @Rule public TemporaryFolder folder = new TemporaryFolder();

  private int oldSampleSize;

  @Before
  public void shrinkSampleTarget() {
    oldSampleSize = TSFileDescriptor.getInstance().getConfig().getAutoSamplePointSize();
    TSFileDescriptor.getInstance().getConfig().setAutoSamplePointSize(128);
  }

  @After
  public void restoreSampleTarget() {
    TSFileDescriptor.getInstance().getConfig().setAutoSamplePointSize(oldSampleSize);
  }

  private File writeAutoFile(int pointCount, TSDataType dataType, AutoValueGenerator generator)
      throws IOException {
    File file = folder.newFile("auto.tsfile");
    try (TsFileIOWriter ioWriter = new TsFileIOWriter(file)) {
      ioWriter.startChunkGroup(
          org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create(DEVICE));
      MeasurementSchema schema =
          new MeasurementSchema(MEASUREMENT, dataType, TSEncoding.AUTO, CompressionType.AUTO);
      ChunkWriterImpl chunkWriter = new ChunkWriterImpl(schema);
      for (int i = 0; i < pointCount; i++) {
        generator.write(chunkWriter, i, i);
      }
      chunkWriter.writeToFileWriter(ioWriter);
      ioWriter.endChunkGroup();
      ioWriter.endFile();
    }
    return file;
  }

  private interface AutoValueGenerator {
    void write(ChunkWriterImpl chunkWriter, long time, int index);
  }

  private List<ChunkMetadata> chunksOf(File file, String measurement) throws IOException {
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      List<org.apache.tsfile.file.metadata.IDeviceID> devices = reader.getAllDevices();
      assertEquals(1, devices.size());
      return reader.getChunkMetadataList(devices.get(0), measurement, false);
    }
  }

  private void assertConcreteCodecOnWire(File file, int expectedPoints) throws IOException {
    List<ChunkMetadata> chunks = chunksOf(file, MEASUREMENT);
    assertEquals(1, chunks.size());
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      ChunkHeader header = reader.readChunkHeader(chunks.get(0).getOffsetOfChunkHeader());
      assertNotEquals(
          "AUTO must never reach the chunk header", TSEncoding.AUTO, header.getEncodingType());
      assertNotEquals(
          "AUTO must never reach the chunk header",
          CompressionType.AUTO,
          header.getCompressionType());
      assertEquals(expectedPoints, chunks.get(0).getNumOfPoints());
    }
  }

  private void assertReadBack(File file, int expectedPoints, long seedOffset) throws IOException {
    try (TsFileReader reader = new TsFileReader(new TsFileSequenceReader(file.getPath()))) {
      QueryExpression query =
          QueryExpression.create(
              java.util.Collections.singletonList(new Path(DEVICE, MEASUREMENT, true)), null);
      int seen = 0;
      try (org.apache.tsfile.read.query.dataset.QueryDataSet dataSet = reader.query(query)) {
        while (dataSet.hasNext()) {
          RowRecord record = (RowRecord) dataSet.next();
          assertEquals(seedOffset + seen, record.getTimestamp());
          long value = record.getFields().get(0).getLongV();
          assertEquals(seedOffset + seen, value);
          seen++;
        }
      }
      assertEquals(expectedPoints, seen);
    }
  }

  @Test
  public void testAutoLongsOverSampleTarget() throws IOException {
    int points = 300;
    File file =
        writeAutoFile(
            points,
            TSDataType.INT64,
            (chunkWriter, time, index) -> chunkWriter.write(time, (long) index));
    assertConcreteCodecOnWire(file, points);
    assertReadBack(file, points, 0);
  }

  @Test
  public void testAutoLongsUnderSampleTargetSealsAndDecides() throws IOException {
    int points = 50;
    File file =
        writeAutoFile(
            points,
            TSDataType.INT64,
            (chunkWriter, time, index) -> chunkWriter.write(time, (long) index));
    assertConcreteCodecOnWire(file, points);
    assertReadBack(file, points, 0);
  }

  @Test
  public void testAutoDoublesRoundTrip() throws IOException {
    int points = 200;
    Random random = new Random(11);
    double[] raw = new double[points];
    for (int i = 0; i < points; i++) {
      raw[i] = 20.0 + random.nextGaussian();
    }
    File file = folder.newFile("auto-double.tsfile");
    try (TsFileIOWriter ioWriter = new TsFileIOWriter(file)) {
      ioWriter.startChunkGroup(
          org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create(DEVICE));
      MeasurementSchema schema =
          new MeasurementSchema(
              MEASUREMENT, TSDataType.DOUBLE, TSEncoding.AUTO, CompressionType.AUTO);
      ChunkWriterImpl chunkWriter = new ChunkWriterImpl(schema);
      for (int i = 0; i < points; i++) {
        chunkWriter.write(i, raw[i]);
      }
      chunkWriter.writeToFileWriter(ioWriter);
      ioWriter.endChunkGroup();
      ioWriter.endFile();
    }
    assertConcreteCodecOnWire(file, points);

    int seen = 0;
    try (TsFileReader reader = new TsFileReader(new TsFileSequenceReader(file.getPath()))) {
      QueryExpression query =
          QueryExpression.create(
              java.util.Collections.singletonList(new Path(DEVICE, MEASUREMENT, true)), null);
      try (org.apache.tsfile.read.query.dataset.QueryDataSet dataSet = reader.query(query)) {
        while (dataSet.hasNext()) {
          RowRecord record = (RowRecord) dataSet.next();
          assertEquals(seen, record.getTimestamp());
          assertEquals(
              "mismatch at index " + seen,
              raw[seen],
              record.getFields().get(0).getDoubleV(),
              1e-12);
          seen++;
        }
      }
    }
    assertEquals(points, seen);
  }

  @Test
  public void testBatchWriteCrossingSampleTarget() throws IOException {
    File file = folder.newFile("auto-batch.tsfile");
    int points = 200;
    long[] times = new long[points];
    long[] values = new long[points];
    for (int i = 0; i < points; i++) {
      times[i] = i;
      values[i] = 1_000_000L + i;
    }
    try (TsFileIOWriter ioWriter = new TsFileIOWriter(file)) {
      ioWriter.startChunkGroup(
          org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create(DEVICE));
      MeasurementSchema schema =
          new MeasurementSchema(
              MEASUREMENT, TSDataType.INT64, TSEncoding.AUTO, CompressionType.AUTO);
      ChunkWriterImpl chunkWriter = new ChunkWriterImpl(schema);
      chunkWriter.write(times, values, points);
      chunkWriter.writeToFileWriter(ioWriter);
      ioWriter.endChunkGroup();
      ioWriter.endFile();
    }
    assertConcreteCodecOnWire(file, points);
  }

  @Test
  public void testNonAutoChunkUnchanged() throws IOException {
    File file = folder.newFile("plain.tsfile");
    int points = 150;
    try (TsFileIOWriter ioWriter = new TsFileIOWriter(file)) {
      ioWriter.startChunkGroup(
          org.apache.tsfile.file.metadata.IDeviceID.Factory.DEFAULT_FACTORY.create(DEVICE));
      MeasurementSchema schema =
          new MeasurementSchema(
              MEASUREMENT, TSDataType.INT64, TSEncoding.TS_2DIFF, CompressionType.LZ4);
      ChunkWriterImpl chunkWriter = new ChunkWriterImpl(schema);
      for (int i = 0; i < points; i++) {
        chunkWriter.write(i, (long) i);
      }
      chunkWriter.writeToFileWriter(ioWriter);
      ioWriter.endChunkGroup();
      ioWriter.endFile();
    }
    List<ChunkMetadata> chunks = chunksOf(file, MEASUREMENT);
    assertEquals(1, chunks.size());
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      ChunkHeader header = reader.readChunkHeader(chunks.get(0).getOffsetOfChunkHeader());
      assertEquals(TSEncoding.TS_2DIFF, header.getEncodingType());
      assertEquals(CompressionType.LZ4, header.getCompressionType());
    }
  }
}
