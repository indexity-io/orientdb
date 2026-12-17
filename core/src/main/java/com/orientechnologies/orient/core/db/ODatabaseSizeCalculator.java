package com.orientechnologies.orient.core.db;

import com.orientechnologies.orient.core.index.OIndex;
import com.orientechnologies.orient.core.metadata.schema.OClass;
import com.orientechnologies.orient.core.storage.OStorage;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Collects database, class, index, and cluster size metrics independently of their presentation.
 */
public final class ODatabaseSizeCalculator {
  private ODatabaseSizeCalculator() {}

  public static DatabaseSize calculateSize(ODatabaseDocumentInternal database) {
    final OStorage storage = database.getStorage();
    final List<ClassSize> classSizes = new ArrayList<>();
    long databaseDiskSize = 0;
    long indexSize = 0;
    long luceneIndexSize = 0;
    long indexEntryCount = 0;
    long luceneIndexEntryCount = 0;
    Map<String, SizeMetrics> indexMetrics = new HashMap<>();
    // Use the database registry to include standalone indexes and count inherited indexes once.
    for (OIndex index : database.getMetadata().getIndexManagerInternal().getIndexes(database)) {
      SizeMetrics metrics = calculateIndexSize(index);
      indexMetrics.put(index.getName(), metrics);
      indexSize += metrics.getFileSize();
      indexEntryCount += metrics.getCount();
      if ("LUCENE".equalsIgnoreCase(index.getAlgorithm())) {
        luceneIndexSize += metrics.getFileSize();
        luceneIndexEntryCount += metrics.getCount();
      }
    }

    for (OClass clazz : database.getMetadata().getImmutableSchemaSnapshot().getClasses()) {
      long classDiskSize = 0;
      long classRecordSize = 0;
      List<SizeMetrics> indexSizes = new ArrayList<>();
      List<SizeMetrics> clusterSizes = new ArrayList<>();
      for (OIndex index : clazz.getIndexes()) {
        SizeMetrics metrics =
            indexMetrics.computeIfAbsent(index.getName(), name -> calculateIndexSize(index));
        classDiskSize += metrics.getFileSize();
        indexSizes.add(metrics);
      }
      for (int id : clazz.getClusterIds()) {
        if (id != -1) {
          long clusterDiskSize = storage.getClusterFileSizeById(id);
          long clusterRecordSize = storage.getClusterRecordsSizeById(id);
          classDiskSize += clusterDiskSize;
          classRecordSize += clusterRecordSize;
          clusterSizes.add(
              new SizeMetrics(
                  database.getClusterNameById(id),
                  clusterRecordSize,
                  clusterDiskSize,
                  database.countClusterElements(id)));
        }
      }
      databaseDiskSize += classDiskSize;
      classSizes.add(
          new ClassSize(
              clazz.getName(),
              classRecordSize,
              classDiskSize,
              database.countClass(clazz.getName()),
              indexSizes,
              clusterSizes));
    }

    // Preserve DB SIZE's database-level record size, which comes from the storage.
    return new DatabaseSize(
        database.getName(),
        storage.getSize(),
        databaseDiskSize,
        storage.countRecords(),
        classSizes,
        luceneIndexSize,
        indexSize,
        luceneIndexEntryCount,
        indexEntryCount);
  }

  private static SizeMetrics calculateIndexSize(OIndex index) {
    return new SizeMetrics(
        index.getName(), 0, index.getInternal().getFileSize(), index.getInternal().size());
  }

  /** Size values are in bytes; count is the number of records or index entries. */
  public static class SizeMetrics {
    private final String name;
    private final long recordSize;
    private final long fileSize;
    private final long count;

    private SizeMetrics(String name, long recordSize, long fileSize, long count) {
      this.name = name;
      this.recordSize = recordSize;
      this.fileSize = fileSize;
      this.count = count;
    }

    public String getName() {
      return name;
    }

    public long getRecordSize() {
      return recordSize;
    }

    public long getFileSize() {
      return fileSize;
    }

    public long getCount() {
      return count;
    }
  }

  public static final class ClassSize extends SizeMetrics {
    private final List<SizeMetrics> indexes;
    private final List<SizeMetrics> clusters;

    private ClassSize(
        String name,
        long recordSize,
        long fileSize,
        long count,
        List<SizeMetrics> indexes,
        List<SizeMetrics> clusters) {
      super(name, recordSize, fileSize, count);
      this.indexes = Collections.unmodifiableList(new ArrayList<>(indexes));
      this.clusters = Collections.unmodifiableList(new ArrayList<>(clusters));
    }

    public List<SizeMetrics> getIndexes() {
      return indexes;
    }

    public List<SizeMetrics> getClusters() {
      return clusters;
    }
  }

  public static final class DatabaseSize extends SizeMetrics {
    private final List<ClassSize> classes;
    private final long luceneIndexSize;
    private final long indexSize;
    private final long luceneIndexEntryCount;
    private final long indexEntryCount;

    private DatabaseSize(
        String name,
        long recordSize,
        long fileSize,
        long count,
        List<ClassSize> classes,
        long luceneIndexSize,
        long indexSize,
        long luceneIndexEntryCount,
        long indexEntryCount) {
      super(name, recordSize, fileSize, count);
      this.classes = Collections.unmodifiableList(new ArrayList<>(classes));
      this.luceneIndexSize = luceneIndexSize;
      this.indexSize = indexSize;
      this.luceneIndexEntryCount = luceneIndexEntryCount;
      this.indexEntryCount = indexEntryCount;
    }

    public List<ClassSize> getClasses() {
      return classes;
    }

    /** Total file size of all Lucene indexes in bytes. */
    public long getLuceneIndexSize() {
      return luceneIndexSize;
    }

    /** Total file size of all indexes in bytes, including Lucene indexes. */
    public long getIndexSize() {
      return indexSize;
    }

    /** Total number of entries across all Lucene indexes. */
    public long getLuceneIndexEntryCount() {
      return luceneIndexEntryCount;
    }

    /** Total number of entries across all indexes, including Lucene indexes. */
    public long getIndexEntryCount() {
      return indexEntryCount;
    }
  }
}
