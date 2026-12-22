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
import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.SDTEncoder;
import org.apache.tsfile.encoding.encoder.TSEncodingBuilder;
import org.apache.tsfile.encoding.selector.AutoEncodingSelector;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.write.page.PageBodyEncoder;
import org.apache.tsfile.write.page.PageWriter;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.util.function.Function;

public class ChunkWriterImpl implements IChunkWriter {

  private static final Logger logger = LoggerFactory.getLogger(ChunkWriterImpl.class);

  private final IMeasurementSchema measurementSchema;

  private ICompressor compressor;

  private final EncryptParameter encryptParam;
  private long chunkOrdinal = -1;

  /** schema encoding or compression is AUTO: sample leading points, trial, commit, replay. */
  private final boolean autoEncoding;

  private final boolean autoCompression;
  private final boolean autoMode;
  private boolean decisionMade = true;
  private int sampleTarget;
  private int sampleCount;
  private long[] sampleTimes;
  private Object sampleValues;

  /** concrete encoding committed by the selector; null while undecided. */
  private TSEncoding decidedEncoding;

  /** all pages of this chunk. */
  private final PublicBAOS pageBuffer;

  private int numOfPages;

  private long pageDataSize;

  /** write data into current page */
  private PageWriter pageWriter;

  /** page size threshold. */
  private final long pageSizeThreshold;

  private final int maxNumberOfPointsInPage;

  /** value count in current page. */
  private int valueCountInOnePageForNextCheck;

  // initial value for valueCountInOnePageForNextCheck
  private static final int MINIMUM_RECORD_COUNT_FOR_CHECK = 1500;

  /** statistic of this chunk. */
  private Statistics statistics;

  /** SDT parameters */
  private boolean isSdtEncoding;

  // When the ChunkWriter WILL write the last data point in the chunk, set it to true to tell SDT
  // saves the point.
  private boolean isLastPoint;
  // do not re-execute SDT compression when merging chunks
  private boolean isMerging;
  private SDTEncoder sdtEncoder;

  private static final String LOSS = "loss";
  private static final String SDT = "sdt";
  private static final String SDT_COMP_DEV = "compdev";
  private static final String SDT_COMP_MIN_TIME = "compmintime";
  private static final String SDT_COMP_MAX_TIME = "compmaxtime";

  /** first page info */
  private int sizeWithoutStatistic;

  private Statistics<?> firstPageStatistics;

  /**
   * @param schema schema of this measurement
   */
  public ChunkWriterImpl(IMeasurementSchema schema) {
    this(schema, EncryptUtils.getEncryptParameter(), 0);
  }

  public ChunkWriterImpl(IMeasurementSchema schema, EncryptParameter encryptParam) {
    this(schema, encryptParam, 0);
  }

  /**
   * Creates a chunk writer whose value encoder reserves space for the expected page value count.
   *
   * @param schema schema of this measurement
   * @param encryptParam encryption parameters
   * @param initialValueCount expected number of values in a page
   */
  public ChunkWriterImpl(
      IMeasurementSchema schema, EncryptParameter encryptParam, int initialValueCount) {
    this(schema, encryptParam, initialValueCount, 0);
  }

  /**
   * Creates a chunk writer with initial value encoder and output-buffer capacities.
   *
   * @param schema schema of this measurement
   * @param encryptParam encryption parameters
   * @param initialValueCount expected number of values in a page
   * @param valueOutInitialCapacity initial encoded values buffer capacity in bytes
   */
  public ChunkWriterImpl(
      IMeasurementSchema schema,
      EncryptParameter encryptParam,
      int initialValueCount,
      int valueOutInitialCapacity) {
    this.measurementSchema = schema;
    this.autoEncoding = schema.getEncodingType() == TSEncoding.AUTO;
    this.autoCompression = schema.getCompressor() == CompressionType.AUTO;
    this.autoMode = autoEncoding || autoCompression;
    this.compressor =
        ICompressor.getCompressor(
            autoCompression ? CompressionType.UNCOMPRESSED : schema.getCompressor());
    this.encryptParam = encryptParam;
    this.chunkOrdinal = nextChunkOrdinal();
    this.pageBuffer = new PublicBAOS();

    this.pageSizeThreshold = TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    this.maxNumberOfPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    // initial check of memory usage. So that we have enough data to make an initial prediction
    this.valueCountInOnePageForNextCheck = MINIMUM_RECORD_COUNT_FOR_CHECK;

    // init statistics for this chunk and page
    this.statistics = Statistics.getStatsByType(measurementSchema.getType());

    this.pageWriter =
        new PageWriter(
            measurementSchema, this.encryptParam, initialValueCount, valueOutInitialCapacity);
    this.pageWriter.setChunkOrdinal(chunkOrdinal);

    if (autoMode) {
      this.decisionMade = false;
      this.sampleTarget =
          Math.max(1, TSFileDescriptor.getInstance().getConfig().getAutoSamplePointSize());
      this.sampleTimes = new long[sampleTarget];
      this.sampleValues = newSampleValues(measurementSchema.getType(), sampleTarget);
    }

    // check if the measurement schema uses SDT
    checkSdtEncoding();
    if (autoMode && isSdtEncoding) {
      // SDT is a lossy pre-filter that rewrites points before encoding; combining it with a
      // decision made on buffered raw points would measure the wrong data. AUTO wins, SDT is
      // skipped for this chunk.
      this.isSdtEncoding = false;
      this.sdtEncoder = null;
    }
  }

  public ChunkWriterImpl(IMeasurementSchema schema, boolean isMerging) {
    this(schema);
    this.isMerging = isMerging;
  }

  public ChunkWriterImpl(
      IMeasurementSchema schema, boolean isMerging, EncryptParameter encryptParam) {
    this(schema, encryptParam);
    this.isMerging = isMerging;
  }

  private long nextChunkOrdinal() {
    return encryptParam != null && encryptParam.isTdePageAead()
        ? encryptParam.nextChunkOrdinal()
        : -1;
  }

  private void checkSdtEncoding() {
    if (measurementSchema.getProps() != null && !isMerging) {
      if (measurementSchema.getProps().getOrDefault(LOSS, "").equals(SDT)) {
        isSdtEncoding = true;
        sdtEncoder = new SDTEncoder();
      }

      if (isSdtEncoding && measurementSchema.getProps().containsKey(SDT_COMP_DEV)) {
        sdtEncoder.setCompDeviation(
            Double.parseDouble(measurementSchema.getProps().get(SDT_COMP_DEV)));
      }

      if (isSdtEncoding && measurementSchema.getProps().containsKey(SDT_COMP_MIN_TIME)) {
        sdtEncoder.setCompMinTime(
            Long.parseLong(measurementSchema.getProps().get(SDT_COMP_MIN_TIME)));
      }

      if (isSdtEncoding && measurementSchema.getProps().containsKey(SDT_COMP_MAX_TIME)) {
        sdtEncoder.setCompMaxTime(
            Long.parseLong(measurementSchema.getProps().get(SDT_COMP_MAX_TIME)));
      }
    }
  }

  public void write(long time, long value) {
    if (bufferingSample()) {
      bufferSample(time, value);
      return;
    }
    // store last point for sdtEncoding, it still needs to go through encoding process
    // in case it exceeds compdev and needs to store second last point
    if (!isSdtEncoding || sdtEncoder.encodeLong(time, value)) {
      pageWriter.write(
          isSdtEncoding ? sdtEncoder.getTime() : time,
          isSdtEncoding ? sdtEncoder.getLongValue() : value);
    }
    if (isSdtEncoding && isLastPoint) {
      pageWriter.write(time, value);
    }
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long time, int value) {
    if (bufferingSample()) {
      bufferSample(time, value);
      return;
    }
    if (!isSdtEncoding || sdtEncoder.encodeInt(time, value)) {
      pageWriter.write(
          isSdtEncoding ? sdtEncoder.getTime() : time,
          isSdtEncoding ? sdtEncoder.getIntValue() : value);
    }
    if (isSdtEncoding && isLastPoint) {
      pageWriter.write(time, value);
    }
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long time, boolean value) {
    if (bufferingSample()) {
      bufferSample(time, value);
      return;
    }
    pageWriter.write(time, value);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long time, float value) {
    if (bufferingSample()) {
      bufferSample(time, value);
      return;
    }
    if (!isSdtEncoding || sdtEncoder.encodeFloat(time, value)) {
      pageWriter.write(
          isSdtEncoding ? sdtEncoder.getTime() : time,
          isSdtEncoding ? sdtEncoder.getFloatValue() : value);
    }
    // store last point for sdt encoding
    if (isSdtEncoding && isLastPoint) {
      pageWriter.write(time, value);
    }
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long time, double value) {
    if (bufferingSample()) {
      bufferSample(time, value);
      return;
    }
    if (!isSdtEncoding || sdtEncoder.encodeDouble(time, value)) {
      pageWriter.write(
          isSdtEncoding ? sdtEncoder.getTime() : time,
          isSdtEncoding ? sdtEncoder.getDoubleValue() : value);
    }
    if (isSdtEncoding && isLastPoint) {
      pageWriter.write(time, value);
    }
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long time, Binary value) {
    if (bufferingSample()) {
      bufferSample(time, value);
      return;
    }
    pageWriter.write(time, value);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, int[] values, int batchSize) {
    if (bufferingSample()) {
      appendSample(timestamps, values, batchSize);
      maybeDecide();
      return;
    }
    if (isSdtEncoding) {
      batchSize = sdtEncoder.encode(timestamps, values, batchSize);
    }
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, long[] values, int batchSize) {
    if (bufferingSample()) {
      appendSample(timestamps, values, batchSize);
      maybeDecide();
      return;
    }
    if (isSdtEncoding) {
      batchSize = sdtEncoder.encode(timestamps, values, batchSize);
    }
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, boolean[] values, int batchSize) {
    if (bufferingSample()) {
      appendSample(timestamps, values, batchSize);
      maybeDecide();
      return;
    }
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, float[] values, int batchSize) {
    if (bufferingSample()) {
      appendSample(timestamps, values, batchSize);
      maybeDecide();
      return;
    }
    if (isSdtEncoding) {
      batchSize = sdtEncoder.encode(timestamps, values, batchSize);
    }
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, double[] values, int batchSize) {
    if (bufferingSample()) {
      appendSample(timestamps, values, batchSize);
      maybeDecide();
      return;
    }
    if (isSdtEncoding) {
      batchSize = sdtEncoder.encode(timestamps, values, batchSize);
    }
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  public void write(long[] timestamps, Binary[] values, int batchSize) {
    if (bufferingSample()) {
      appendSample(timestamps, values, batchSize);
      maybeDecide();
      return;
    }
    pageWriter.write(timestamps, values, batchSize);
    checkPageSizeAndMayOpenANewPage();
  }

  /** True while an AUTO chunk is still collecting its leading-point sample. */
  private boolean bufferingSample() {
    return autoMode && !decisionMade;
  }

  private static Object newSampleValues(TSDataType dataType, int capacity) {
    switch (dataType) {
      case BOOLEAN:
        return new boolean[capacity];
      case INT32:
      case DATE:
        return new int[capacity];
      case INT64:
      case TIMESTAMP:
        return new long[capacity];
      case FLOAT:
        return new float[capacity];
      case DOUBLE:
        return new double[capacity];
      case TEXT:
      case STRING:
      case BLOB:
      case OBJECT:
        return new Binary[capacity];
      default:
        throw new UnsupportedOperationException("Unsupported data type for AUTO: " + dataType);
    }
  }

  private void ensureSampleCapacity(int total) {
    if (total <= sampleTimes.length) {
      return;
    }
    int newCapacity = Math.max(total, sampleTimes.length * 2);
    long[] newTimes = new long[newCapacity];
    System.arraycopy(sampleTimes, 0, newTimes, 0, sampleCount);
    sampleTimes = newTimes;
    Object newValues = newSampleValues(measurementSchema.getType(), newCapacity);
    switch (measurementSchema.getType()) {
      case BOOLEAN:
        System.arraycopy((boolean[]) sampleValues, 0, newValues, 0, sampleCount);
        break;
      case INT32:
      case DATE:
        System.arraycopy((int[]) sampleValues, 0, newValues, 0, sampleCount);
        break;
      case INT64:
      case TIMESTAMP:
        System.arraycopy((long[]) sampleValues, 0, newValues, 0, sampleCount);
        break;
      case FLOAT:
        System.arraycopy((float[]) sampleValues, 0, newValues, 0, sampleCount);
        break;
      case DOUBLE:
        System.arraycopy((double[]) sampleValues, 0, newValues, 0, sampleCount);
        break;
      default:
        System.arraycopy((Binary[]) sampleValues, 0, newValues, 0, sampleCount);
        break;
    }
    sampleValues = newValues;
  }

  private void bufferSample(long time, long value) {
    ensureSampleCapacity(sampleCount + 1);
    sampleTimes[sampleCount] = time;
    ((long[]) sampleValues)[sampleCount] = value;
    sampleCount++;
    if (sampleCount >= sampleTarget) {
      decideAndReplay();
    }
  }

  private void bufferSample(long time, int value) {
    ensureSampleCapacity(sampleCount + 1);
    sampleTimes[sampleCount] = time;
    ((int[]) sampleValues)[sampleCount] = value;
    sampleCount++;
    if (sampleCount >= sampleTarget) {
      decideAndReplay();
    }
  }

  private void bufferSample(long time, boolean value) {
    ensureSampleCapacity(sampleCount + 1);
    sampleTimes[sampleCount] = time;
    ((boolean[]) sampleValues)[sampleCount] = value;
    sampleCount++;
    if (sampleCount >= sampleTarget) {
      decideAndReplay();
    }
  }

  private void bufferSample(long time, float value) {
    ensureSampleCapacity(sampleCount + 1);
    sampleTimes[sampleCount] = time;
    ((float[]) sampleValues)[sampleCount] = value;
    sampleCount++;
    if (sampleCount >= sampleTarget) {
      decideAndReplay();
    }
  }

  private void bufferSample(long time, double value) {
    ensureSampleCapacity(sampleCount + 1);
    sampleTimes[sampleCount] = time;
    ((double[]) sampleValues)[sampleCount] = value;
    sampleCount++;
    if (sampleCount >= sampleTarget) {
      decideAndReplay();
    }
  }

  private void bufferSample(long time, Binary value) {
    ensureSampleCapacity(sampleCount + 1);
    sampleTimes[sampleCount] = time;
    ((Binary[]) sampleValues)[sampleCount] = value;
    sampleCount++;
    if (sampleCount >= sampleTarget) {
      decideAndReplay();
    }
  }

  private void appendSample(long[] timestamps, Object values, int batchSize) {
    ensureSampleCapacity(sampleCount + batchSize);
    System.arraycopy(timestamps, 0, sampleTimes, sampleCount, batchSize);
    System.arraycopy(values, 0, sampleValues, sampleCount, batchSize);
    sampleCount += batchSize;
  }

  /** Decides when the sample reaches the configured target, then commits and replays it. */
  private void maybeDecide() {
    if (sampleCount >= sampleTarget) {
      decideAndReplay();
    }
  }

  /**
   * Trials candidate encodings and compression types on the buffered sample, installs the winners
   * on the page writer, and replays the sample through the normal write path so the buffered points
   * land in pages exactly as if they had been streamed.
   */
  private void decideAndReplay() {
    try {
      TSDataType dataType = measurementSchema.getType();

      // trial-encode the time column with an independent encoder of the schema's time encoding
      TSEncoding timeEncoding =
          TSEncoding.valueOf(TSFileDescriptor.getInstance().getConfig().getTimeEncoder());
      Encoder timeTrial =
          TSEncodingBuilder.getEncodingBuilder(timeEncoding).getEncoder(TSDataType.TIMESTAMP);
      PublicBAOS timeOut = new PublicBAOS();
      for (int i = 0; i < sampleCount; i++) {
        timeTrial.encode(sampleTimes[i], timeOut);
      }
      timeTrial.flush(timeOut);

      // pick the value encoding on the sample; a non-AUTO encoding keeps its schema encoder
      Encoder trialValueEncoder;
      if (autoEncoding) {
        AutoEncodingSelector.Decision decision =
            AutoEncodingSelector.selectEncoding(
                dataType, measurementSchema.getProps(), sampleTimes, sampleValues, sampleCount);
        decidedEncoding = decision.getEncoding();
        trialValueEncoder = decision.getValueEncoder();
      } else {
        decidedEncoding = measurementSchema.getEncodingType();
        trialValueEncoder =
            TSEncodingBuilder.getEncodingBuilder(decidedEncoding).getEncoder(dataType, 0);
      }

      // trial-encode the value column with an independent encoder of the winning type
      PublicBAOS valueOut = new PublicBAOS();
      encodeSampleInto(trialValueEncoder, dataType, sampleValues, sampleCount, valueOut);
      trialValueEncoder.flush(valueOut);

      // pick the compression on the assembled page body; non-AUTO keeps its schema type
      CompressionType compression;
      if (autoCompression) {
        compression =
            AutoEncodingSelector.selectCompression(
                AutoEncodingSelector.assemblePageBody(timeOut, valueOut));
      } else {
        compression = measurementSchema.getCompressor();
      }

      // install winners: a fresh value encoder with clean streaming state for the replay
      Encoder installedValueEncoder =
          TSEncodingBuilder.getEncodingBuilder(decidedEncoding).getEncoder(dataType, 0);
      pageWriter.setValueEncoder(installedValueEncoder);
      this.compressor = ICompressor.getCompressor(compression);
      pageWriter.setCompressor(this.compressor);

      logger.debug(
          Messages.get("log.write.auto_decision_selected"),
          measurementSchema.getMeasurementName(),
          decidedEncoding,
          compression,
          sampleCount);
    } catch (IOException e) {
      // Selection is best-effort: fall back to the schema defaults on any trial failure.
      logger.warn(
          Messages.get("log.write.auto_decision_fallback"),
          measurementSchema.getMeasurementName(),
          e);
      decidedEncoding =
          measurementSchema.getEncodingType() == TSEncoding.AUTO
              ? TSEncoding.PLAIN
              : measurementSchema.getEncodingType();
      this.compressor =
          ICompressor.getCompressor(
              measurementSchema.getCompressor() == CompressionType.AUTO
                  ? CompressionType.UNCOMPRESSED
                  : measurementSchema.getCompressor());
      pageWriter.setValueEncoder(
          TSEncodingBuilder.getEncodingBuilder(decidedEncoding)
              .getEncoder(measurementSchema.getType(), 0));
      pageWriter.setCompressor(this.compressor);
    } finally {
      decisionMade = true;
    }

    replaySample();
    releaseSample();
    checkPageSizeAndMayOpenANewPage();
  }

  private static void encodeSampleInto(
      Encoder encoder, TSDataType dataType, Object values, int count, PublicBAOS out)
      throws IOException {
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
        default:
          encoder.encode(((Binary[]) values)[i], out);
          break;
      }
    }
  }

  /** Pushes the buffered sample through the normal per-point write path. */
  private void replaySample() {
    switch (measurementSchema.getType()) {
      case BOOLEAN:
        {
          boolean[] v = (boolean[]) sampleValues;
          for (int i = 0; i < sampleCount; i++) {
            pageWriter.write(sampleTimes[i], v[i]);
          }
          break;
        }
      case INT32:
      case DATE:
        {
          int[] v = (int[]) sampleValues;
          for (int i = 0; i < sampleCount; i++) {
            pageWriter.write(sampleTimes[i], v[i]);
          }
          break;
        }
      case INT64:
      case TIMESTAMP:
        {
          long[] v = (long[]) sampleValues;
          for (int i = 0; i < sampleCount; i++) {
            pageWriter.write(sampleTimes[i], v[i]);
          }
          break;
        }
      case FLOAT:
        {
          float[] v = (float[]) sampleValues;
          for (int i = 0; i < sampleCount; i++) {
            pageWriter.write(sampleTimes[i], v[i]);
          }
          break;
        }
      case DOUBLE:
        {
          double[] v = (double[]) sampleValues;
          for (int i = 0; i < sampleCount; i++) {
            pageWriter.write(sampleTimes[i], v[i]);
          }
          break;
        }
      default:
        {
          Binary[] v = (Binary[]) sampleValues;
          for (int i = 0; i < sampleCount; i++) {
            pageWriter.write(sampleTimes[i], v[i]);
          }
          break;
        }
    }
  }

  private void releaseSample() {
    sampleTimes = null;
    sampleValues = null;
  }

  /**
   * check occupied memory size, if it exceeds the PageSize threshold, construct a page and put it
   * to pageBuffer
   */
  private void checkPageSizeAndMayOpenANewPage() {
    if (pageWriter.getPointNumber() == maxNumberOfPointsInPage) {
      logger.debug(Messages.get("log.write.chunk_writer_write_page"), measurementSchema);
      writePageToPageBuffer();
    } else if (pageWriter.getPointNumber()
        >= valueCountInOnePageForNextCheck) { // need to check memory size
      // not checking the memory used for every value
      long currentPageSize = pageWriter.estimateMaxMemSize();
      if (currentPageSize > pageSizeThreshold) { // memory size exceeds threshold
        // we will write the current page
        logger.debug(
            Messages.get("log.write.page_enough_size"),
            measurementSchema.getMeasurementName(),
            pageSizeThreshold,
            currentPageSize,
            pageWriter.getPointNumber());
        writePageToPageBuffer();
        valueCountInOnePageForNextCheck = MINIMUM_RECORD_COUNT_FOR_CHECK;
      } else {
        // reset the valueCountInOnePageForNextCheck for the next page
        valueCountInOnePageForNextCheck =
            (int) (((float) pageSizeThreshold / currentPageSize) * pageWriter.getPointNumber());
      }
    }
  }

  private void writePageToPageBuffer() {
    try {
      if (numOfPages == 0) { // record the firstPageStatistics
        this.firstPageStatistics = pageWriter.getStatistics();
        this.sizeWithoutStatistic =
            pageWriter.writePageHeaderAndDataIntoBuff(pageBuffer, true, numOfPages);
      } else if (numOfPages == 1) { // put the firstPageStatistics into pageBuffer
        byte[] b = pageBuffer.toByteArray();
        pageBuffer.reset();
        pageBuffer.write(b, 0, this.sizeWithoutStatistic);
        firstPageStatistics.serialize(pageBuffer);
        pageBuffer.write(b, this.sizeWithoutStatistic, b.length - this.sizeWithoutStatistic);
        pageWriter.writePageHeaderAndDataIntoBuff(pageBuffer, false, numOfPages);
        firstPageStatistics = null;
      } else {
        pageWriter.writePageHeaderAndDataIntoBuff(pageBuffer, false, numOfPages);
      }
      pageDataSize += pageWriter.getLastPageDataSize();

      // update statistics of this chunk
      numOfPages++;
      this.statistics.mergeStatistics(pageWriter.getStatistics());
    } catch (IOException e) {
      logger.error(Messages.get("log.write.chunk_writer_page_error"), e);
    } finally {
      // clear start time stamp for next initializing
      pageWriter.reset(measurementSchema);
    }
  }

  @Override
  public void writeToFileWriter(TsFileIOWriter tsfileWriter) throws IOException {
    writeToFileWriter(tsfileWriter, null);
  }

  @Override
  public void writeToFileWriter(
      TsFileIOWriter tsfileWriter, Function<String, String> measurementNameRemapper)
      throws IOException {
    sealCurrentPage();
    writeAllPagesOfChunkToTsFile(tsfileWriter, statistics, measurementNameRemapper);

    // reinit this chunk writer
    pageBuffer.reset();
    pageDataSize = 0;
    numOfPages = 0;
    sizeWithoutStatistic = 0;
    firstPageStatistics = null;
    this.statistics = Statistics.getStatsByType(measurementSchema.getType());
    this.chunkOrdinal = nextChunkOrdinal();
    if (pageWriter != null) {
      pageWriter.setChunkOrdinal(chunkOrdinal);
    }
  }

  @Override
  public long estimateMaxSeriesMemSize() {
    return pageBuffer.size()
        + pageWriter.estimateMaxMemSize()
        + PageHeader.estimateMaxPageHeaderSizeWithoutStatistics()
        + pageWriter.getStatistics().getSerializedSize();
  }

  @Override
  public long getSerializedChunkSize() {
    if (pageBuffer.size() == 0) {
      return 0;
    }
    // return the serialized size of the chunk header + all pages
    return ChunkHeader.getSerializedSize(
            measurementSchema.getMeasurementName(),
            pageBuffer.size(),
            chunkOrdinal >= 0 ? encryptParam.getChunkAuthenticationSize() : 0)
        + (long) pageBuffer.size();
  }

  @Override
  public void sealCurrentPage() {
    if (bufferingSample() && sampleCount > 0) {
      // chunk ends before the sample target: decide on what was buffered, then seal
      decideAndReplay();
    }
    if (pageWriter != null && pageWriter.getPointNumber() > 0) {
      writePageToPageBuffer();
    }
  }

  @Override
  public void clearPageWriter() {
    pageWriter = null;
  }

  @Override
  public boolean checkIsUnsealedPageOverThreshold(
      long size, long pointNum, boolean returnTrueIfPageEmpty) {
    if (returnTrueIfPageEmpty && pageWriter.getPointNumber() == 0) {
      // return true if there is no unsealed page
      return true;
    }
    return pageWriter.getPointNumber() >= pointNum || pageWriter.estimateMaxMemSize() >= size;
  }

  @Override
  public boolean checkIsChunkSizeOverThreshold(
      long size, long pointNum, boolean returnTrueIfChunkEmpty) {
    if (returnTrueIfChunkEmpty && statistics.getCount() + pageWriter.getPointNumber() == 0) {
      // return true if there is no unsealed chunk
      return true;
    }
    return estimateMaxSeriesMemSize() >= size
        || statistics.getCount() + pageWriter.getPointNumber() >= pointNum;
  }

  @Override
  public boolean isEmpty() {
    return statistics.getCount() + pageWriter.getPointNumber() == 0;
  }

  public TSDataType getDataType() {
    return measurementSchema.getType();
  }

  /**
   * write the page header and data into the PageWriter's output stream. @NOTE: for upgrading
   * 0.11/v2 to 0.12/v3 TsFile
   */
  public void writePageHeaderAndDataIntoBuff(ByteBuffer data, PageHeader header)
      throws PageException {
    if (chunkOrdinal >= 0) {
      throw new org.apache.tsfile.exception.encrypt.EncryptException(
          Messages.get("error.write.aead_raw_page_copy_unsupported"));
    }
    writePageHeaderAndDataIntoBuffInternal(data, header);
  }

  /**
   * Writes a compressed but unencrypted page body using the target chunk encryption context. The
   * page body is encrypted by this writer according to the target encryption mode.
   */
  public void writePlaintextPageHeaderAndDataIntoBuff(
      ByteBuffer compressedPlaintextPageData, PageHeader plaintextPageHeader) throws PageException {
    ByteBuffer pageData =
        PageBodyEncoder.encryptPageBody(
            compressedPlaintextPageData,
            plaintextPageHeader.getUncompressedSize(),
            encryptParam,
            numOfPages,
            chunkOrdinal);
    PageHeader pageHeader = plaintextPageHeader;
    if (pageData != compressedPlaintextPageData) {
      pageHeader =
          new PageHeader(
              plaintextPageHeader.getUncompressedSize(),
              pageData.remaining(),
              plaintextPageHeader.getStatistics());
      pageHeader.setModified(plaintextPageHeader.isModified());
    }
    writePageHeaderAndDataIntoBuffInternal(pageData, pageHeader);
  }

  /** Page serialization hook for subclasses that need to track the written page layout. */
  protected void writePageHeaderAndDataIntoBuffInternal(ByteBuffer data, PageHeader header)
      throws PageException {
    // write the page header to pageBuffer
    try {
      logger.debug(Messages.get("log.write.page_header_flush_start"), pageBuffer.size());
      // serialize pageHeader  see writePageToPageBuffer method
      if (numOfPages == 0) { // record the firstPageStatistics
        this.firstPageStatistics = header.getStatistics();
        this.sizeWithoutStatistic +=
            ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getUncompressedSize(), pageBuffer);
        this.sizeWithoutStatistic +=
            ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getCompressedSize(), pageBuffer);
      } else if (numOfPages == 1) { // put the firstPageStatistics into pageBuffer
        byte[] b = pageBuffer.toByteArray();
        pageBuffer.reset();
        pageBuffer.write(b, 0, this.sizeWithoutStatistic);
        firstPageStatistics.serialize(pageBuffer);
        pageBuffer.write(b, this.sizeWithoutStatistic, b.length - this.sizeWithoutStatistic);
        ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getUncompressedSize(), pageBuffer);
        ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getCompressedSize(), pageBuffer);
        header.getStatistics().serialize(pageBuffer);
        firstPageStatistics = null;
      } else {
        ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getUncompressedSize(), pageBuffer);
        ReadWriteForEncodingUtils.writeUnsignedVarInt(header.getCompressedSize(), pageBuffer);
        header.getStatistics().serialize(pageBuffer);
      }
      logger.debug(
          Messages.get("log.write.page_header_flush_done"),
          header,
          measurementSchema.getMeasurementName(),
          pageBuffer.size());

      statistics.mergeStatistics(header.getStatistics());

    } catch (IOException e) {
      throw new PageException(Messages.get("error.write.page_write_header_io_exception"), e);
    }
    numOfPages++;
    // write page content to temp PBAOS
    pageDataSize += data.remaining();
    try (WritableByteChannel channel = Channels.newChannel(pageBuffer)) {
      channel.write(data);
    } catch (IOException e) {
      throw new PageException(e);
    }
  }

  /**
   * write the page to specified IOWriter.
   *
   * @param writer the specified IOWriter
   * @param statistics the chunk statistics
   * @param measurementNameRemapper
   * @throws IOException exception in IO
   */
  private void writeAllPagesOfChunkToTsFile(
      TsFileIOWriter writer,
      Statistics<? extends Serializable> statistics,
      Function<String, String> measurementNameRemapper)
      throws IOException {
    if (statistics.getCount() == 0) {
      return;
    }

    // start to write this column chunk
    writer.startFlushChunk(
        measurementNameRemapper == null
            ? measurementSchema.getMeasurementName()
            : measurementNameRemapper.apply(measurementSchema.getMeasurementName()),
        compressor.getType(),
        measurementSchema.getType(),
        decidedEncoding != null ? decidedEncoding : measurementSchema.getEncodingType(),
        statistics,
        pageBuffer.size(),
        numOfPages,
        0,
        chunkOrdinal,
        encryptParam);

    long dataOffset = writer.getPos();

    // write all pages of this column
    writer.writeBytesToStream(pageBuffer, pageDataSize);

    int dataSize = (int) (writer.getPos() - dataOffset);
    if (dataSize != pageBuffer.size()) {
      throw new IOException(
          Messages.format("error.write.chunk_bytes_inconsistent", dataSize, pageBuffer.size()));
    }

    writer.endCurrentChunk();
  }

  public void setIsMerging(boolean isMerging) {
    this.isMerging = isMerging;
  }

  public boolean isMerging() {
    return isMerging;
  }

  public void setLastPoint(boolean isLastPoint) {
    this.isLastPoint = isLastPoint;
  }

  /** Only used for tests. */
  public PageWriter getPageWriter() {
    return pageWriter;
  }

  public int getNumOfPages() {
    return numOfPages;
  }

  /**
   * The encoding committed by the write-path selector; null until the decision is made, and for
   * non-AUTO chunks the schema encoding from the start.
   */
  public TSEncoding getDecidedEncoding() {
    return decidedEncoding;
  }

  /** The compression type currently installed on this chunk writer. */
  public CompressionType getDecidedCompression() {
    return compressor.getType();
  }

  public long getChunkOrdinal() {
    return chunkOrdinal;
  }

  public ByteBuffer getByteBuffer() {
    return ByteBuffer.wrap(pageBuffer.toByteArray());
  }

  public Statistics getStatistics() {
    Statistics copy = Statistics.getStatsByType(statistics.getType());
    copy.mergeStatistics(statistics);
    return copy;
  }
}
