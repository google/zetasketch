/*
 * Copyright 2019 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.zetasketch;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.protobuf.ByteString;
import com.google.protos.zetasketch.Aggregator.AggregatorStateProto;
import com.google.protos.zetasketch.HllplusUnique;
import com.google.protos.zetasketch.HllplusUnique.HyperLogLogPlusUniqueStateProto;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests that exercise the {@link HyperLogLogPlusPlus} merging logic. */
@RunWith(JUnit4.class)
@SuppressWarnings("boxing") // We do not care about boxing performance in tests.
public class HyperLogLogPlusPlusMergeTest {

  @Test
  public void merge_MultipleSparseRepresentationsIntoANormalOne() {
    int normalPrecision = 13;
    HyperLogLogPlusPlus.Builder hllBuilder =
        new HyperLogLogPlusPlus.Builder().normalPrecision(normalPrecision).sparsePrecision(16);

    int numSketches = 100;
    Random random = new Random(123);

    // AggregatorStateProtos to be merged; each gets a subset of values.
    List<AggregatorStateProto> aggStateProtos = new ArrayList<>();
    // The merge result should be equal to this aggregator, to which all values are added.
    HyperLogLogPlusPlus<Long> overallAggregator = hllBuilder.buildForLongs();

    for (int i = 0; i < numSketches; i++) {
      int numValues = random.nextInt((1 << normalPrecision) / 2) + 1;
      HyperLogLogPlusPlus<Long> aggregator = hllBuilder.buildForLongs();

      for (int k = 0; k < numValues; k++) {
        long value = random.nextLong();
        aggregator.add(value);
        overallAggregator.add(value);
      }
      AggregatorStateProto proto = aggregator.serializeToProto();
      assertThat(proto.getExtension(HllplusUnique.hyperloglogplusUniqueState).hasSparseData())
          .isTrue();
      aggStateProtos.add(proto);
    }

    AggregatorStateProto expectedProto = overallAggregator.serializeToProto();
    assertThat(expectedProto.getExtension(HllplusUnique.hyperloglogplusUniqueState).hasSparseData())
        .isFalse();

    HyperLogLogPlusPlus<?> aggregator = HyperLogLogPlusPlus.forProto(aggStateProtos.get(0));
    for (AggregatorStateProto aggProto : aggStateProtos.subList(1, aggStateProtos.size())) {
      aggregator.merge(aggProto);
    }
    assertThat(aggregator.serializeToProto()).isEqualTo(expectedProto);
  }

  /**
   * Verifies that merging a lower-precision sparse sketch into a normal sketch downgrades the
   * target representation.
   */
  @Test
  public void merge_sparseIntoNormalOfHigherPrecision() {
    HyperLogLogPlusPlus<Long> target =
        new HyperLogLogPlusPlus.Builder().normalPrecision(20).noSparseMode().buildForLongs();
    for (long i = 0; i < 10; i++) {
      target.add(i);
    }

    HyperLogLogPlusPlus<Long> source =
        new HyperLogLogPlusPlus.Builder().normalPrecision(15).buildForLongs();
    for (long i = 10; i < 20; i++) {
      source.add(i);
    }

    target.merge(source);
    assertThat(target.getNormalPrecision()).isEqualTo(15);
    assertThat(target.numValues()).isEqualTo(20);
    assertThat(target.longResult()).isEqualTo(20);

    // Without the bug fix, adding after the downgrading merge would throw
    // ArrayIndexOutOfBoundsException (due to the representation having an encoder
    // for precision 20 instead of 15).
    for (long i = 0; i < 10; i++) {
      target.add(i);
    }

    assertThat(target.numValues()).isEqualTo(30);
    assertThat(target.longResult()).isEqualTo(20);
  }

  /**
   * Verifies that buffered elements in a sparse sketch are re-encoded when a subsequent merge
   * downgrades the sketch to an even lower precision.
   */
  @Test
  public void merge_sparseSketches_downgradesBufferedElementsSuccessfully() {
    HyperLogLogPlusPlus<Long> hll19 =
        new HyperLogLogPlusPlus.Builder().normalPrecision(19).buildForLongs();
    HyperLogLogPlusPlus<Long> hll20 =
        new HyperLogLogPlusPlus.Builder().normalPrecision(20).buildForLongs();
    HyperLogLogPlusPlus<Long> hll15 =
        new HyperLogLogPlusPlus.Builder().normalPrecision(15).buildForLongs();
    HyperLogLogPlusPlus<Long> expectedSparse =
        new HyperLogLogPlusPlus.Builder().normalPrecision(15).buildForLongs();
    HyperLogLogPlusPlus<Long> expectedNormal =
        new HyperLogLogPlusPlus.Builder().normalPrecision(15).noSparseMode().buildForLongs();

    for (long i = 0; i < 10; i++) {
      hll20.add(i);
    }
    for (long i = 10; i < 20; i++) {
      hll15.add(i);
    }
    for (long i = 0; i < 20; i++) {
      expectedSparse.add(i);
      expectedNormal.add(i);
    }

    hll19.merge(hll20); // Downgrades HLL-20 elements into hll19's sparse buffer.
    hll19.merge(hll15); // Downgrades target to 15, re-encoding the buffered elements.

    // Verify sparse representation before normalization.
    assertThat(hll19.serializeToProto()).isEqualTo(expectedSparse.serializeToProto());

    // Merge with an empty normal sketch to force normalization.
    // Prior to the bug fix, merging threw ArrayIndexOutOfBoundsException here because
    // the buffered elements retained their higher-precision encoding.
    HyperLogLogPlusPlus<Long> emptyNormal =
        new HyperLogLogPlusPlus.Builder().normalPrecision(15).noSparseMode().buildForLongs();
    hll19.merge(emptyNormal);

    assertThat(hll19.serializeToProto()).isEqualTo(expectedNormal.serializeToProto());
  }

  @Test
  public void merge_sparseWithOutOfBoundsEntryIntoNormal_throwsIllegalArgumentException() {
    HyperLogLogPlusPlus<Long> base =
        new HyperLogLogPlusPlus.Builder().normalPrecision(15).sparsePrecision(20).buildForLongs();
    base.add(1L);
    AggregatorStateProto validProto = base.serializeToProto();
    HyperLogLogPlusUniqueStateProto poisonedExt =
        validProto.getExtension(HllplusUnique.hyperloglogplusUniqueState).toBuilder()
            .setSparseSize(1)
            .setSparseData(
                ByteString.copyFrom(
                    new byte[] {(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x07}))
            .build();
    AggregatorStateProto maliciousProto =
        validProto.toBuilder()
            .setExtension(HllplusUnique.hyperloglogplusUniqueState, poisonedExt)
            .build();

    HyperLogLogPlusPlus<Long> normalTarget =
        new HyperLogLogPlusPlus.Builder().normalPrecision(15).noSparseMode().buildForLongs();
    normalTarget.add(42L);

    assertThrows(IllegalArgumentException.class, () -> normalTarget.merge(maliciousProto));
  }

  @Test
  public void merge_sparseWithOutOfBoundsEntryIntoSparse_throwsIllegalArgumentException() {
    HyperLogLogPlusPlus<Long> base =
        new HyperLogLogPlusPlus.Builder().normalPrecision(15).sparsePrecision(20).buildForLongs();
    base.add(1L);
    AggregatorStateProto validProto = base.serializeToProto();
    HyperLogLogPlusUniqueStateProto poisonedExt =
        validProto.getExtension(HllplusUnique.hyperloglogplusUniqueState).toBuilder()
            .setSparseSize(1)
            .setSparseData(
                ByteString.copyFrom(
                    new byte[] {(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x07}))
            .build();
    AggregatorStateProto maliciousProto =
        validProto.toBuilder()
            .setExtension(HllplusUnique.hyperloglogplusUniqueState, poisonedExt)
            .build();

    HyperLogLogPlusPlus<Long> sparseTarget =
        new HyperLogLogPlusPlus.Builder().normalPrecision(15).sparsePrecision(20).buildForLongs();
    sparseTarget.add(2L);

    assertThrows(IllegalArgumentException.class, () -> sparseTarget.merge(maliciousProto));
  }

  // Reproducing test for https://github.com/google/zetasketch/issues/17
  @Test
  public void merge_sparseIntoSparse_doesNotMutateSourceSketch() {
    HyperLogLogPlusPlus<String> source = new HyperLogLogPlusPlus.Builder().buildForStrings();
    source.add("a");
    source.serializeToByteArray(); // Flushes "a" to sparseData.
    source.add("b"); // Keeps "b" in the buffer.

    HyperLogLogPlusPlus<String> target = new HyperLogLogPlusPlus.Builder().buildForStrings();
    target.merge(source);

    assertThat(source.longResult()).isEqualTo(2);
    assertThat(target.longResult()).isEqualTo(2);
  }

  @Test
  public void merge_sparseIntoNormal_doesNotMutateSourceSketch() {
    HyperLogLogPlusPlus<String> source = new HyperLogLogPlusPlus.Builder().buildForStrings();
    source.add("a");
    source.serializeToByteArray(); // Flushes "a" to sparseData.
    source.add("b"); // Keeps "b" in the buffer.

    HyperLogLogPlusPlus<String> target =
        new HyperLogLogPlusPlus.Builder().noSparseMode().buildForStrings();
    target.merge(source);

    assertThat(source.longResult()).isEqualTo(2);
    assertThat(target.longResult()).isEqualTo(2);
  }
}
