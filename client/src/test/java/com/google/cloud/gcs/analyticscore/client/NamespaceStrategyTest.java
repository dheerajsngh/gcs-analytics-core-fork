/*
 * Copyright 2026 Google LLC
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

package com.google.cloud.gcs.analyticscore.client;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import java.io.InterruptedIOException;
import org.junit.jupiter.api.Test;

class NamespaceStrategyTest {

  private static final String TEST_BUCKET = "test-bucket";

  @Test
  void checkNotInterrupted_notInterrupted_doesNotThrow() {
    GcsItemId itemId = objectId("dir/file.txt");

    assertDoesNotThrow(() -> NamespaceStrategy.checkNotInterrupted(itemId, "deleting"));
  }

  @Test
  void checkNotInterrupted_interrupted_throwsAndPreservesInterruptStatus() {
    GcsItemId itemId = objectId("dir/file.txt");
    Thread.currentThread().interrupt();
    try {
      InterruptedIOException e =
          assertThrows(
              InterruptedIOException.class,
              () -> NamespaceStrategy.checkNotInterrupted(itemId, "renaming"));

      assertThat(e)
          .hasMessageThat()
          .isEqualTo("Interrupted while renaming: gs://test-bucket/dir/file.txt");
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void checkNotInterrupted_invalidArguments_throws() {
    GcsItemId itemId = objectId("dir/file.txt");

    assertThrows(
        NullPointerException.class, () -> NamespaceStrategy.checkNotInterrupted(null, "deleting"));
    assertThrows(
        IllegalArgumentException.class, () -> NamespaceStrategy.checkNotInterrupted(itemId, null));
    assertThrows(
        IllegalArgumentException.class, () -> NamespaceStrategy.checkNotInterrupted(itemId, ""));
  }

  @Test
  void itemIdWithPositiveGeneration_itemIdHasPositiveGeneration_returnsSameItemId() {
    GcsItemId idWithGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName("a/b")
            .setContentGeneration(42L)
            .build();
    GcsItemInfo info =
        GcsItemInfo.builder().setItemId(idWithGen).setSize(10L).setContentGeneration(99L).build();

    assertThat(NamespaceStrategy.itemIdWithPositiveGeneration(info)).isSameInstanceAs(idWithGen);
  }

  @Test
  void itemIdWithPositiveGeneration_onlyItemInfoHasPositiveGeneration_attachesGeneration() {
    GcsItemId idWithoutGen = objectId("a/b");
    GcsItemId idWithZeroGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName("a/b")
            .setContentGeneration(0L)
            .build();
    GcsItemId expected =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName("a/b")
            .setContentGeneration(77L)
            .build();

    assertThat(
            NamespaceStrategy.itemIdWithPositiveGeneration(
                GcsItemInfo.builder()
                    .setItemId(idWithoutGen)
                    .setSize(10L)
                    .setContentGeneration(77L)
                    .build()))
        .isEqualTo(expected);
    assertThat(
            NamespaceStrategy.itemIdWithPositiveGeneration(
                GcsItemInfo.builder()
                    .setItemId(idWithZeroGen)
                    .setSize(10L)
                    .setContentGeneration(77L)
                    .build()))
        .isEqualTo(expected);
  }

  @Test
  void itemIdWithPositiveGeneration_noPositiveGeneration_stripsGeneration() {
    GcsItemId plain = objectId("a/b");
    GcsItemId idWithZeroGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName("a/b")
            .setContentGeneration(0L)
            .build();
    GcsItemId idWithNegativeGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName("a/b")
            .setContentGeneration(-5L)
            .build();

    assertThat(
            NamespaceStrategy.itemIdWithPositiveGeneration(
                GcsItemInfo.builder().setItemId(plain).setSize(10L).build()))
        .isSameInstanceAs(plain);
    assertThat(
            NamespaceStrategy.itemIdWithPositiveGeneration(
                GcsItemInfo.builder()
                    .setItemId(idWithZeroGen)
                    .setSize(10L)
                    .setContentGeneration(0L)
                    .build()))
        .isEqualTo(plain);
    assertThat(
            NamespaceStrategy.itemIdWithPositiveGeneration(
                GcsItemInfo.builder()
                    .setItemId(idWithNegativeGen)
                    .setSize(10L)
                    .setContentGeneration(-1L)
                    .build()))
        .isEqualTo(plain);
    assertThrows(
        NullPointerException.class, () -> NamespaceStrategy.itemIdWithPositiveGeneration(null));
  }

  @Test
  void strategyConstructors_storeOptionsAndRejectNullArguments() {
    GcsClient client = mock(GcsClient.class);
    GcsFileSystemOptions customOptions =
        GcsFileSystemOptions.builder().setHnsApiEnabled(false).build();
    GcsFileSystemOptions defaultOptions = GcsFileSystemOptions.builder().build();

    assertThat(new FlatNamespaceStrategyImpl(client).getFileSystemOptions())
        .isEqualTo(defaultOptions);
    assertThat(new FlatNamespaceStrategyImpl(client, customOptions).getFileSystemOptions())
        .isSameInstanceAs(customOptions);
    assertThat(new HierarchicalNamespaceStrategyImpl(client).getFileSystemOptions())
        .isEqualTo(defaultOptions);
    assertThat(new HierarchicalNamespaceStrategyImpl(client, customOptions).getFileSystemOptions())
        .isSameInstanceAs(customOptions);

    assertThrows(NullPointerException.class, () -> new FlatNamespaceStrategyImpl(null));
    assertThrows(
        NullPointerException.class, () -> new FlatNamespaceStrategyImpl(null, customOptions));
    assertThrows(NullPointerException.class, () -> new FlatNamespaceStrategyImpl(client, null));
    assertThrows(NullPointerException.class, () -> new HierarchicalNamespaceStrategyImpl(null));
    assertThrows(
        NullPointerException.class,
        () -> new HierarchicalNamespaceStrategyImpl(null, customOptions));
    assertThrows(
        NullPointerException.class, () -> new HierarchicalNamespaceStrategyImpl(client, null));
  }

  @Test
  void signatures_doNotExposeGuavaTypes() {
    ApiSignatureTestUtils.assertNoGuavaTypesInSignatures(
        NamespaceStrategy.class, GcsFileSystemImpl.ImplicitParentRepair.class);
  }

  private static GcsItemId objectId(String objectName) {
    return GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(objectName).build();
  }
}
