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

import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.TSEncodingBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.PublicBAOS;

import org.junit.Test;

import java.io.IOException;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class AutoEncodingSelectorTest {

  private static long trialSize(TSEncoding encoding, TSDataType type, long[] times, long[] values)
      throws IOException {
    TSEncodingBuilder builder = TSEncodingBuilder.getEncodingBuilder(encoding);
    builder.initFromProps(null);
    Encoder encoder = builder.getEncoder(type);
    PublicBAOS out = new PublicBAOS();
    for (int i = 0; i < values.length; i++) {
      encoder.encode(values[i], out);
    }
    encoder.flush(out);
    return out.size();
  }

  @Test
  public void testConstantLongsBeatPlain() throws IOException {
    int count = 512;
    long[] times = new long[count];
    long[] values = new long[count];
    for (int i = 0; i < count; i++) {
      times[i] = i;
      values[i] = 42;
    }
    AutoEncodingSelector.Decision decision =
        AutoEncodingSelector.selectEncoding(TSDataType.INT64, null, times, values, count);
    assertNotNull(decision.getValueEncoder());
    long plainSize = trialSize(TSEncoding.PLAIN, TSDataType.INT64, times, values);
    long chosenSize = trialSize(decision.getEncoding(), TSDataType.INT64, times, values);
    assertTrue(
        "expected chosen encoding to beat PLAIN on constant data, chosen=" + decision.getEncoding(),
        chosenSize < plainSize);
  }

  @Test
  public void testRandomDoublesStayInCandidateSet() {
    int count = 512;
    long[] times = new long[count];
    double[] values = new double[count];
    Random random = new Random(42);
    for (int i = 0; i < count; i++) {
      times[i] = i;
      values[i] = random.nextDouble();
    }
    AutoEncodingSelector.Decision decision =
        AutoEncodingSelector.selectEncoding(TSDataType.DOUBLE, null, times, values, count);
    List<TSEncoding> candidates = AutoEncodingSelector.candidateEncodings(TSDataType.DOUBLE);
    assertTrue(
        "chosen encoding " + decision.getEncoding() + " not in candidate set",
        candidates.contains(decision.getEncoding()));
    assertNotNull(decision.getValueEncoder());
  }

  @Test
  public void testCompressionTrialsKeepEveryWinnerAvailable() {
    byte[] body = new byte[4096];
    for (int i = 0; i < body.length; i++) {
      body[i] = (byte) (i % 8);
    }
    CompressionType chosen = AutoEncodingSelector.selectCompression(body);
    assertTrue(
        "chosen compression " + chosen + " must be concrete",
        chosen != CompressionType.AUTO && chosen != null);
  }

  @Test
  public void testCompressionOnHighEntropyDataKeepsBaseline() {
    byte[] body = new byte[4096];
    new Random(7).nextBytes(body);
    CompressionType chosen = AutoEncodingSelector.selectCompression(body);
    // Either nothing beats the raw size (UNCOMPRESSED) or a candidate wins; AUTO never escapes.
    assertTrue(chosen != CompressionType.AUTO);
  }

  @Test
  public void testCandidateEncodingsCoverTypes() {
    assertTrue(
        AutoEncodingSelector.candidateEncodings(TSDataType.INT64)
            .containsAll(
                java.util.Arrays.asList(TSEncoding.RLE, TSEncoding.TS_2DIFF, TSEncoding.GORILLA)));
    assertTrue(
        AutoEncodingSelector.candidateEncodings(TSDataType.TEXT)
            .containsAll(java.util.Arrays.asList(TSEncoding.PLAIN, TSEncoding.DICTIONARY)));
  }

  @Test
  public void testAssemblePageBodyLayout() throws IOException {
    PublicBAOS timeOut = new PublicBAOS();
    PublicBAOS valueOut = new PublicBAOS();
    timeOut.write(new byte[] {1, 2, 3});
    valueOut.write(new byte[] {4, 5});
    byte[] body = AutoEncodingSelector.assemblePageBody(timeOut, valueOut);
    // var-int time length (3) followed by time bytes then value bytes
    assertEquals(6, body.length);
    assertEquals(3, body[0]);
    assertEquals(1, body[1]);
    assertEquals(4, body[4]);
  }
}
