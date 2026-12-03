/*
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
package org.gbif.crawler.common;

import org.gbif.api.model.crawler.CrawlJob;
import org.gbif.api.model.crawler.FinishReason;
import org.gbif.api.model.crawler.ProcessState;
import org.gbif.common.messaging.api.MessagePublisher;
import org.gbif.common.messaging.api.messages.DatasetBasedMessage;
import org.gbif.crawler.abcda.downloader.DownloaderService;
import org.gbif.crawler.constants.CrawlerNodePaths;
import org.gbif.utils.HttpClient;
import org.gbif.utils.HttpUtil;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Date;
import java.util.UUID;

import javax.annotation.Nullable;

import org.apache.curator.framework.CuratorFramework;
import org.apache.http.HttpStatus;
import org.apache.http.StatusLine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import com.codahale.metrics.Counter;
import com.codahale.metrics.MetricRegistry;

import static org.gbif.crawler.CrawlerCoordinatorServiceImpl.EML_URL_PROPERTY;
import static org.gbif.crawler.common.ZookeeperUtils.createOrUpdate;
import static org.gbif.crawler.common.ZookeeperUtils.updateCounter;
import static org.gbif.crawler.common.ZookeeperUtils.updateDate;
import static org.gbif.crawler.constants.CrawlerNodePaths.*;

/**
 * Consumer of a crawler queue that runs the actual archive download and emits a message when done.
 */
public abstract class DownloadCrawlConsumer extends CrawlConsumer {

  private static final Logger LOG = LoggerFactory.getLogger(DownloadCrawlConsumer.class);

  private static final MetricRegistry METRIC_REGISTRY = new MetricRegistry();

  /**
   * How much later the archive's Last-Modified must be than the EML endpoint's for the archive
   * metadata to win. Publishers like the IPT write the EML and the archive in one publication,
   * with the archive finished seconds to minutes later; that must not count as a newer archive.
   */
  static final long ARCHIVE_NEWER_TOLERANCE_MS = 24L * 60 * 60 * 1000;

  private final Counter startedDownloads =
    METRIC_REGISTRY.counter(MetricRegistry.name(DownloaderService.class, "startedDownloads"));
  private final Counter failedDownloads =
    METRIC_REGISTRY.counter(MetricRegistry.name(DownloaderService.class, "failedDownloads"));
  private final Counter notModified =
    METRIC_REGISTRY.counter(MetricRegistry.name(DownloaderService.class, "notModified"));

  private final File archiveRepository;

  private final HttpClient client;

  protected final SizeLimits limits;

  public DownloadCrawlConsumer(
    CuratorFramework curator,
    MessagePublisher publisher,
    File archiveRepository,
    int httpTimeout) {
    this(
      curator, publisher, archiveRepository, httpTimeout, new SizeLimits(), new HostRestrictions());
  }

  public DownloadCrawlConsumer(
    CuratorFramework curator,
    MessagePublisher publisher,
    File archiveRepository,
    int httpTimeout,
    SizeLimits limits,
    HostRestrictions hostRestrictions) {
    super(curator, publisher);
    this.limits = limits;
    this.archiveRepository = archiveRepository;
    if (!archiveRepository.exists() || !archiveRepository.isDirectory()) {
      throw new IllegalArgumentException(
        "Archive repository needs to be an existing directory: "
        + archiveRepository.getAbsolutePath());
    }
    if (!archiveRepository.canWrite()) {
      throw new IllegalArgumentException(
        "Archive repository directory not writable: " + archiveRepository.getAbsolutePath());
    }

    client =
      SizeLimitedHttpClient.newMultithreadedClient(
        httpTimeout, 25, 2, limits.maxDownloadBytes, hostRestrictions.dnsResolver());
  }

  @Override
  protected void crawl(UUID datasetKey, CrawlJob crawlJob) throws Exception {
    // The started crawl is declared in zookeeper by putting the date into
    // /crawls/UUID/startedCrawling
    updateDate(curator, datasetKey, CrawlerNodePaths.STARTED_CRAWLING);
    startedDownloads.inc();

    // DWCA downloaded archives are kept as archiveRepository/datasetKey/datasetKey.dwca and
    // datasetKey.attempt.dwca
    // ABCDA downloaded archives are kept as archiveRepository/datasetKey.abcda and
    // datasetKey.attempt.abcda
    final File datasetDirectory = getArchiveDirectory(archiveRepository, datasetKey);
    datasetDirectory.mkdirs();

    // we keep the file (potentially compressed) forever and use it to retrieve the last modified
    // for conditional gets
    final File localFile = new File(datasetDirectory, datasetKey + getSuffix());
    // Downloads go to a temporary file first, so a failed or oversized download never replaces or
    // removes the last good archive. Unique per run, as runs for the same dataset can overlap.
    final File downloadFile =
      new File(
        datasetDirectory, datasetKey + getSuffix() + "." + UUID.randomUUID() + ".download");

    try (MDC.MDCCloseable ignored1 = MDC.putCloseable("datasetKey", datasetKey.toString());
         MDC.MDCCloseable ignored2 =
           MDC.putCloseable("attempt", String.valueOf(crawlJob.getAttempt()))) {
      // Sub-try so the MDC is still present for the exception logging.
      try {
        LOG.info("Start download of archive from {} to {}", crawlJob.getTargetUrl(), localFile);
        Date lastModified = localFile.exists() ? new Date(localFile.lastModified()) : null;
        long downloadStart = System.currentTimeMillis();
        StatusLine status =
          client.downloadIfModifiedSince(
            crawlJob.getTargetUrl().toURL(), lastModified, downloadFile, true);
        if (HttpUtil.success(status) && downloadFile.exists()) {
          // Before the archive replaces the last one and the attempt is marked as processed
          checkDownload(downloadFile);
          // A rename keeps the Last-Modified time set from the server, used for the next request
          Files.move(
            downloadFile.toPath(), localFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
        }

        if (status.getStatusCode() == HttpStatus.SC_NOT_MODIFIED) {
          if (linkAttemptFile(datasetDirectory, datasetKey, crawlJob, localFile)) {
            // The archive is unchanged, but a separate EML endpoint may have changed on its own
            downloadEndpointEml(
              datasetDirectory, datasetKey, crawlJob, localFile.lastModified());
            afterNotModified(datasetKey, crawlJob, datasetDirectory, localFile);
            notModified(datasetKey);
          } else {
            duplicateAttempt(datasetKey, crawlJob);
          }
        } else if (HttpUtil.success(status)) {
          if (linkAttemptFile(datasetDirectory, datasetKey, crawlJob, localFile)) {
            downloadEndpointEml(
              datasetDirectory, datasetKey, crawlJob, lastModified(localFile, downloadStart));
            afterSuccessfulDownload(datasetKey, crawlJob, localFile);
            success(datasetKey, crawlJob);
          } else {
            duplicateAttempt(datasetKey, crawlJob);
          }
        } else {
          failed(datasetKey);
          throw new IllegalStateException(
            "HTTP "
            + status.getStatusCode()
            + ". Failed to download archive for dataset "
            + datasetKey
            + " from "
            + crawlJob.getTargetUrl());
        }
      } catch (SizeLimitExceededException e) {
        LOG.error(
          "Archive for dataset [{}] from [{}] is too large: {}",
          crawlJob.getDatasetKey(),
          crawlJob.getTargetUrl(),
          e.getMessage());
        failed(datasetKey);
        throw new RuntimeException(e);

      } catch (IOException e) {
        LOG.error(
          "Failed to download archive for dataset [{}] from [{}]",
          crawlJob.getDatasetKey(),
          crawlJob.getTargetUrl(),
          e);
        failed(datasetKey);
        throw new RuntimeException(e);

      } finally {
        Files.deleteIfExists(downloadFile.toPath());
        // finished crawl
        updateDate(curator, datasetKey, CrawlerNodePaths.FINISHED_CRAWLING);
      }
    }
  }

  /**
   * Links the just-downloaded archive to its attempt-numbered file name (e.g.
   * {@code datasetKey.attempt.dwcdp}).
   *
   * @return true if a new link was created; false if the attempt file already existed, meaning
   *     this crawl attempt was already processed concurrently (e.g. a duplicate queue message,
   *     or two runs racing each other) - the caller must not proceed to trigger downstream
   *     processing again in that case, see {@link #duplicateAttempt(UUID, CrawlJob)}.
   */
  /**
   * Checks a new download before it replaces the current archive. By default checks the unpacked
   * size against the {@link SizeLimits}.
   *
   * @throws SizeLimitExceededException to reject the download
   */
  protected void checkDownload(File download) throws IOException {
    ArchiveSizeChecker.check(download, limits);
  }

  boolean linkAttemptFile(File datasetDirectory, UUID datasetKey, CrawlJob crawlJob, File localFile)
    throws IOException {
    File attemptFile =
      new File(datasetDirectory, datasetKey + "." + crawlJob.getAttempt() + getSuffix());
    try {
      Files.createLink(attemptFile.toPath(), localFile.toPath());
      return true;
    } catch (FileAlreadyExistsException e) {
      LOG.warn(
        "Attempt file [{}] for dataset [{}] attempt [{}] already exists - this attempt was "
        + "likely already processed concurrently (e.g. a duplicate queue message)",
        attemptFile, datasetKey, crawlJob.getAttempt());
      return false;
    }
  }

  /**
   * The server's Last-Modified of a file just downloaded to {@code file}, or null if the server
   * didn't send one. The HTTP client sets the file's modification time from the Last-Modified
   * header; without the header the file keeps the time it was written, which is not before
   * {@code downloadStart}.
   */
  @Nullable
  static Long lastModified(File file, long downloadStart) {
    long lastModified = file.lastModified();
    return lastModified > 0 && lastModified < downloadStart ? lastModified : null;
  }

  /**
   * Downloads the dataset's separate EML endpoint, if the coordinator put one in the crawl job
   * (DwC-DP and COLDP only), to {@link EndpointEml#file}. Metasync then prefers it over the
   * metadata in the archive. It is always downloaded, also when the archive was not modified, as
   * the EML can change on its own.
   *
   * <p>The EML is not kept when the archive is more recent, i.e. both have a Last-Modified and the
   * archive's is more than {@link #ARCHIVE_NEWER_TOLERANCE_MS} later, so metasync uses the
   * archive's own metadata. When either Last-Modified is unknown the EML is kept.
   *
   * <p>Failure is not fatal: the data is still processed, but {@link EndpointEml#failedMarker} is
   * written so metasync leaves the registry metadata unchanged for this attempt.
   *
   * @param archiveLastModified the archive's Last-Modified, null if unknown
   */
  void downloadEndpointEml(
    File datasetDirectory, UUID datasetKey, CrawlJob crawlJob, @Nullable Long archiveLastModified) {
    String emlUrl = crawlJob.getProperty(EML_URL_PROPERTY);
    if (emlUrl == null) {
      return;
    }
    File emlFile = EndpointEml.file(datasetDirectory, datasetKey, crawlJob.getAttempt());
    try {
      LOG.info("Start download of EML endpoint from {} to {}", emlUrl, emlFile);
      long downloadStart = System.currentTimeMillis();
      StatusLine status = client.download(URI.create(emlUrl), emlFile);
      if (!HttpUtil.success(status)) {
        LOG.warn(
          "HTTP {} downloading EML endpoint [{}] for dataset [{}], metadata will not be updated",
          status.getStatusCode(), emlUrl, datasetKey);
        emlDownloadFailed(datasetDirectory, datasetKey, crawlJob, emlFile);
        return;
      }
      Long emlLastModified = lastModified(emlFile, downloadStart);
      if (archiveLastModified != null
          && emlLastModified != null
          && archiveLastModified - emlLastModified > ARCHIVE_NEWER_TOLERANCE_MS) {
        LOG.info(
          "Archive of dataset [{}] (Last-Modified {}) is more recent than its EML endpoint "
          + "(Last-Modified {}), using archive metadata instead",
          datasetKey, new Date(archiveLastModified), new Date(emlLastModified));
        Files.deleteIfExists(emlFile.toPath());
      }
    } catch (Exception e) {
      LOG.warn(
        "Failed to download EML endpoint [{}] for dataset [{}], metadata will not be updated",
        emlUrl, datasetKey, e);
      emlDownloadFailed(datasetDirectory, datasetKey, crawlJob, emlFile);
    }
  }

  private static void emlDownloadFailed(
    File datasetDirectory, UUID datasetKey, CrawlJob crawlJob, File emlFile) {
    File marker = EndpointEml.failedMarker(datasetDirectory, datasetKey, crawlJob.getAttempt());
    try {
      Files.deleteIfExists(emlFile.toPath());
      Files.write(marker.toPath(), new byte[0]);
    } catch (IOException e) {
      LOG.warn("Unable to clean up EML file {} or write marker {}", emlFile, marker, e);
    }
  }

  /**
   * Called when this crawl attempt turns out to be a duplicate of one already processed
   * concurrently (see {@link #linkAttemptFile}). We still mark the crawl as finished in
   * ZooKeeper so nothing is left dangling, but deliberately do NOT call {@link #success} or
   * {@link #notModified}: both publish a "download finished" message, and the other, already-
   * completed run for this same attempt will (or already did) publish its own - sending a second
   * one here would cause this attempt to run through the full downstream pipeline twice.
   *
   * <p>We also deliberately do NOT write {@link CrawlerNodePaths#FINISHED_REASON} here: we can't
   * tell whether this run is racing ahead of or behind the genuine run for this attempt, so
   * writing e.g. {@code ABORT} risks overwriting the correct {@code NORMAL}/{@code NOT_MODIFIED}
   * the other run sets - in either order. Leaving it alone means whichever run actually completed
   * the real work gets to record why it finished.
   */
  protected void duplicateAttempt(UUID datasetKey, CrawlJob crawlJob) {
    LOG.warn(
      "Dataset [{}] attempt [{}] was already processed concurrently; marking finished without "
      + "triggering downstream processing again",
      datasetKey, crawlJob.getAttempt());
    createOrUpdate(curator, datasetKey, PROCESS_STATE_OCCURRENCE, ProcessState.FINISHED);
    createOrUpdate(curator, datasetKey, PROCESS_STATE_CHECKLIST, ProcessState.FINISHED);
    createOrUpdate(curator, datasetKey, PROCESS_STATE_SAMPLE, ProcessState.FINISHED);
  }

  protected void failed(UUID datasetKey) {
    failedDownloads.inc();
    createOrUpdate(curator, datasetKey, FINISHED_REASON, FinishReason.ABORT);
    // we don't know the kind of dataset, so we just put all states to finish
    createOrUpdate(curator, datasetKey, PROCESS_STATE_OCCURRENCE, ProcessState.FINISHED);
    createOrUpdate(curator, datasetKey, PROCESS_STATE_CHECKLIST, ProcessState.FINISHED);
    createOrUpdate(curator, datasetKey, PROCESS_STATE_SAMPLE, ProcessState.FINISHED);
  }

  protected void notModified(UUID datasetKey) {
    notModified.inc();
    LOG.info("Archive for dataset [{}] not modified. Crawl finished", datasetKey);
    // If the archive wasn't modified we are done processing, so we need to update ZooKeeper to
    // reflect this
    createOrUpdate(curator, datasetKey, FINISHED_REASON, FinishReason.NOT_MODIFIED);
    // we don't know the kind of dataset, so we just put all states to finish
    createOrUpdate(curator, datasetKey, PROCESS_STATE_OCCURRENCE, ProcessState.FINISHED);
    createOrUpdate(curator, datasetKey, PROCESS_STATE_CHECKLIST, ProcessState.FINISHED);
    createOrUpdate(curator, datasetKey, PROCESS_STATE_SAMPLE, ProcessState.FINISHED);
  }

  /** For archive types we don't (yet) validate or otherwise process, the crawl process is now complete. */
  protected void finishedWithoutFurtherProcessing(UUID datasetKey) {
    LOG.info("Mark dataset [{}] as finished (no further processing here). Crawl finished", datasetKey);
    // we don't know the kind of dataset, so we just put all states to finish
    createOrUpdate(curator, datasetKey, PROCESS_STATE_OCCURRENCE, ProcessState.FINISHED);
    createOrUpdate(curator, datasetKey, PROCESS_STATE_CHECKLIST, ProcessState.FINISHED);
    createOrUpdate(curator, datasetKey, PROCESS_STATE_SAMPLE, ProcessState.FINISHED);
  }

  protected void success(UUID datasetKey, CrawlJob crawlJob) {
    updateCounter(curator, datasetKey, PAGES_CRAWLED, 1L);
    LOG.info("Successfully downloaded new archive for dataset [{}]", datasetKey);
    // send download success message
    try {
      publisher.send(createFinishedMessage(crawlJob));
    } catch (IOException e) {
      LOG.error(
        "Failed to send download finished message for crawl [{}]", crawlJob.getDatasetKey(), e);
    }
    // The crawl finished normally, processing still to run
    createOrUpdate(curator, datasetKey, FINISHED_REASON, FinishReason.NORMAL);
  }

  protected abstract DatasetBasedMessage createFinishedMessage(CrawlJob crawlJob);

  /**
   * Hook for archive types that need extra work immediately after a successful download, before the
   * "download finished" message is published.
   */
  protected void afterSuccessfulDownload(UUID datasetKey, CrawlJob crawlJob, File localFile)
    throws IOException {}

  /**
   * Hook called when the archive was not modified, after the dataset's EML endpoint (if any) was
   * downloaded to {@link EndpointEml#file}. No "download finished" message is sent in this case,
   * so archive types that take metadata from a separate EML endpoint sync it here.
   *
   * <p>Implementations must not throw: the crawl still finishes as not modified.
   */
  protected void afterNotModified(
    UUID datasetKey, CrawlJob crawlJob, File datasetDirectory, File localFile) {}

  protected abstract String getSuffix();

  protected abstract File getArchiveDirectory(File archiveRepository, UUID datasetKey);
}
