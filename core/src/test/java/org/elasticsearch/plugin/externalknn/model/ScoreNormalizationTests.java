/*
 * Copyright 2026 Eray Arslan and contributors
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

package org.elasticsearch.plugin.externalknn.model;

import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

public class ScoreNormalizationTests extends ESTestCase {

    public void testClampZero() {
        assertThat(ScoreNormalization.CLAMP_ZERO.normalize(0.875d), equalTo(0.875f));
        assertThat(ScoreNormalization.CLAMP_ZERO.normalize(0.0d), equalTo(0.0f));
        assertThat(ScoreNormalization.CLAMP_ZERO.normalize(-5.0d), equalTo(0.0f));
        assertThat(ScoreNormalization.CLAMP_ZERO.normalize(Double.NaN), equalTo(0.0f));
        assertThat(ScoreNormalization.CLAMP_ZERO.normalize(Double.POSITIVE_INFINITY), equalTo(0.0f));
        assertThat(ScoreNormalization.CLAMP_ZERO.normalize(Double.NEGATIVE_INFINITY), equalTo(0.0f));
    }

    public void testSigmoidIsMonotonicAndBounded() {
        float neg = ScoreNormalization.SIGMOID.normalize(-2.0d);
        float zero = ScoreNormalization.SIGMOID.normalize(0.0d);
        float pos = ScoreNormalization.SIGMOID.normalize(2.0d);
        assertThat((double) zero, closeTo(0.5d, 1e-5));
        assertThat(neg, greaterThan(0.0f));
        assertThat(neg, lessThan(zero));
        assertThat(pos, greaterThan(zero));
        assertThat(pos, lessThan(1.0f));
        assertThat(ScoreNormalization.SIGMOID.normalize(Double.NaN), equalTo(0.0f));
        assertThat(ScoreNormalization.SIGMOID.normalize(Double.POSITIVE_INFINITY), equalTo(1.0f));
        assertThat(ScoreNormalization.SIGMOID.normalize(Double.NEGATIVE_INFINITY), equalTo(0.0f));
    }

    public void testPositiveShiftPreservesNegativeOrder() {
        float s1 = ScoreNormalization.POSITIVE_SHIFT.normalize(-10.0d);
        float s2 = ScoreNormalization.POSITIVE_SHIFT.normalize(-1.0d);
        float s3 = ScoreNormalization.POSITIVE_SHIFT.normalize(0.0d);
        float s4 = ScoreNormalization.POSITIVE_SHIFT.normalize(3.5d);
        assertThat(s1, greaterThan(0.0f));
        assertThat(s2, greaterThan(s1));
        assertThat((double) s3, closeTo(1.0d, 1e-5));
        assertThat((double) s4, closeTo(4.5d, 1e-5));
        assertThat(ScoreNormalization.POSITIVE_SHIFT.normalize(Double.NaN), equalTo(0.0f));
    }

    public void testFromStringParsing() {
        assertThat(ScoreNormalization.fromString("clamp_zero"), equalTo(ScoreNormalization.CLAMP_ZERO));
        assertThat(ScoreNormalization.fromString("SIGMOID"), equalTo(ScoreNormalization.SIGMOID));
        assertThat(ScoreNormalization.fromString("positive_shift"), equalTo(ScoreNormalization.POSITIVE_SHIFT));
        expectThrows(IllegalArgumentException.class, () -> ScoreNormalization.fromString("unknown"));
    }
}
