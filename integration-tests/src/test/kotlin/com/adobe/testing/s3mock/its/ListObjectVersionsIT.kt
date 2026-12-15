/*
 *  Copyright 2017-2026 Adobe.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *          http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
package com.adobe.testing.s3mock.its

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.groups.Tuple
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInfo
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus

internal class ListObjectVersionsIT : S3TestBase() {
  private val s3Client: S3Client = createS3Client()

  @Test
  @S3VerifiedSuccess(year = 2025)
  fun listObjectVersions(testInfo: TestInfo) {
    val bucketName = givenBucket(testInfo)
    s3Client.putBucketVersioning {
      it.bucket(bucketName)
      it.versioningConfiguration {
        it.status(BucketVersioningStatus.ENABLED)
      }
    }

    val version1 =
      s3Client
        .putObject(
          {
            it.bucket(bucketName)
            it.key("$UPLOAD_FILE_NAME-1")
          },
          RequestBody.fromFile(UPLOAD_FILE),
        ).versionId()

    val version2 =
      s3Client
        .putObject(
          {
            it.bucket(bucketName)
            it.key("$UPLOAD_FILE_NAME-1")
          },
          RequestBody.fromFile(UPLOAD_FILE),
        ).versionId()

    s3Client
      .listObjectVersions {
        it.bucket(bucketName)
      }.also {
        assertThat(it.versions())
          .hasSize(2)
          .extracting("versionId", "isLatest")
          .containsExactly(Tuple(version2, true), Tuple(version1, false))
      }
  }

  @Test
  @S3VerifiedSuccess(year = 2025)
  fun listObjectVersions_differentObjects(testInfo: TestInfo) {
    val bucketName = givenBucket(testInfo)
    s3Client.putBucketVersioning {
      it.bucket(bucketName)
      it.versioningConfiguration {
        it.status(BucketVersioningStatus.ENABLED)
      }
    }

    val version1 =
      s3Client
        .putObject(
          {
            it.bucket(bucketName)
            it.key("$UPLOAD_FILE_NAME-1")
          },
          RequestBody.fromFile(UPLOAD_FILE),
        ).versionId()

    val version2 =
      s3Client
        .putObject(
          {
            it.bucket(bucketName)
            it.key("$UPLOAD_FILE_NAME-2")
          },
          RequestBody.fromFile(UPLOAD_FILE),
        ).versionId()

    s3Client
      .listObjectVersions {
        it.bucket(bucketName)
      }.also {
        assertThat(it.versions())
          .hasSize(2)
          .extracting("versionId", "isLatest")
          .containsExactly(Tuple(version1, true), Tuple(version2, true))
      }
  }

  @Test
  @S3VerifiedSuccess(year = 2025)
  fun listObjectVersions_noVersioning(testInfo: TestInfo) {
    val bucketName = givenBucket(testInfo)

    s3Client.putObject(
      {
        it.bucket(bucketName)
        it.key("$UPLOAD_FILE_NAME-1")
      },
      RequestBody.fromFile(UPLOAD_FILE),
    )

    s3Client.putObject(
      {
        it.bucket(bucketName)
        it.key("$UPLOAD_FILE_NAME-2")
      },
      RequestBody.fromFile(UPLOAD_FILE),
    )

    s3Client
      .listObjectVersions {
        it.bucket(bucketName)
      }.also {
        assertThat(it.versions())
          .hasSize(2)
          .extracting("versionId", "isLatest")
          .containsExactly(Tuple("null", true), Tuple("null", true))
      }
  }

  @Test
  @S3VerifiedSuccess(year = 2025)
  fun listObjectVersions_deleteMarker(testInfo: TestInfo) {
    val bucketName = givenBucket(testInfo)
    s3Client.putBucketVersioning {
      it.bucket(bucketName)
      it.versioningConfiguration {
        it.status(BucketVersioningStatus.ENABLED)
      }
    }

    val version1 =
      s3Client
        .putObject(
          {
            it.bucket(bucketName)
            it.key("$UPLOAD_FILE_NAME-1")
          },
          RequestBody.fromFile(UPLOAD_FILE),
        ).versionId()

    val version2 =
      s3Client
        .putObject(
          {
            it.bucket(bucketName)
            it.key("$UPLOAD_FILE_NAME-2")
          },
          RequestBody.fromFile(UPLOAD_FILE),
        ).versionId()

    val version3 =
      s3Client
        .putObject(
          {
            it.bucket(bucketName)
            it.key("$UPLOAD_FILE_NAME-3")
          },
          RequestBody.fromFile(UPLOAD_FILE),
        ).versionId()

    s3Client.deleteObject {
      it.bucket(bucketName)
      it.key("$UPLOAD_FILE_NAME-3")
    }

    s3Client
      .listObjectVersions {
        it.bucket(bucketName)
      }.also {
        assertThat(it.versions())
          .hasSize(3)
          .extracting("versionId", "isLatest")
          .containsExactlyInAnyOrder(Tuple(version1, true), Tuple(version2, true), Tuple(version3, false))
        assertThat(it.deleteMarkers())
          .hasSize(1)
          .extracting("key")
          .containsExactly("$UPLOAD_FILE_NAME-3")
      }
  }

  @Test
  @S3VerifiedSuccess(year = 2025)
  fun listObjectVersions_paginatesVersionsAndDeleteMarkers(testInfo: TestInfo) {
    val bucketName = givenBucket(testInfo)
    val key = "versioned-object"
    s3Client.putBucketVersioning {
      it.bucket(bucketName)
      it.versioningConfiguration {
        it.status(BucketVersioningStatus.ENABLED)
      }
    }

    val olderVersion =
      s3Client
        .putObject(
          {
            it.bucket(bucketName)
            it.key(key)
          },
          RequestBody.fromString("older-version"),
        ).versionId()
    val newerVersion =
      s3Client
        .putObject(
          {
            it.bucket(bucketName)
            it.key(key)
          },
          RequestBody.fromString("newer-version"),
        ).versionId()
    s3Client
      .deleteObject {
        it.bucket(bucketName)
        it.key(key)
      }.also {
        assertThat(it.deleteMarker()).isTrue()
      }

    val unpaginatedListing =
      s3Client.listObjectVersions {
        it.bucket(bucketName)
      }
    assertThat(unpaginatedListing.deleteMarkers())
      .hasSize(1)
      .extracting("key", "isLatest")
      .containsExactly(Tuple(key, true))
    val deleteMarker = requireNotNull(unpaginatedListing.deleteMarkers().single().versionId())
    assertThat(deleteMarker)
      .isNotBlank()
      .isNotEqualTo(olderVersion)
      .isNotEqualTo(newerVersion)

    val firstPage =
      s3Client.listObjectVersions {
        it.bucket(bucketName)
        it.maxKeys(1)
      }

    assertThat(firstPage.isTruncated).isTrue()
    assertThat(firstPage.versions()).isEmpty()
    assertThat(firstPage.deleteMarkers()).hasSize(1).extracting("versionId").containsExactly(deleteMarker)
    assertThat(firstPage.nextKeyMarker()).isEqualTo(key)
    assertThat(firstPage.nextVersionIdMarker()).isEqualTo(deleteMarker)

    val secondPage =
      s3Client.listObjectVersions {
        it.bucket(bucketName)
        it.maxKeys(1)
        it.keyMarker(requireNotNull(firstPage.nextKeyMarker()))
        it.versionIdMarker(requireNotNull(firstPage.nextVersionIdMarker()))
      }

    assertThat(secondPage.isTruncated).isTrue()
    assertThat(secondPage.versions()).hasSize(1).extracting("versionId").containsExactly(newerVersion)
    assertThat(secondPage.deleteMarkers()).isEmpty()
    assertThat(secondPage.nextKeyMarker()).isEqualTo(key)
    assertThat(secondPage.nextVersionIdMarker()).isEqualTo(newerVersion)

    val thirdPage =
      s3Client.listObjectVersions {
        it.bucket(bucketName)
        it.maxKeys(1)
        it.keyMarker(requireNotNull(secondPage.nextKeyMarker()))
        it.versionIdMarker(requireNotNull(secondPage.nextVersionIdMarker()))
      }

    assertThat(thirdPage.isTruncated).isFalse()
    assertThat(thirdPage.versions()).hasSize(1).extracting("versionId").containsExactly(olderVersion)
    assertThat(thirdPage.deleteMarkers()).isEmpty()
    assertThat(thirdPage.nextKeyMarker()).isNull()
    assertThat(thirdPage.nextVersionIdMarker()).isNull()
  }
}
