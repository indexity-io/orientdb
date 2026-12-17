package com.orientechnologies.orient.core.sql.executor;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

import com.orientechnologies.orient.core.command.OCommandContext;
import com.orientechnologies.orient.core.db.ODatabaseDocumentInternal;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.ClassSize;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.DatabaseSize;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.SizeMetrics;
import com.orientechnologies.orient.core.index.OIndex;
import com.orientechnologies.orient.core.metadata.schema.OClass;
import com.orientechnologies.orient.core.sql.parser.ODBSizeStatement;
import com.orientechnologies.orient.core.storage.OStorage;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import org.junit.Test;

public class ODBSizeStatementExecutionTest {
  @Test
  public void testSnapshotAndSqlOutputOptions() {
    ODatabaseDocumentInternal database = mock(ODatabaseDocumentInternal.class, RETURNS_DEEP_STUBS);
    OStorage storage = mock(OStorage.class);
    OClass clazz = mock(OClass.class);
    OIndex index = mock(OIndex.class, RETURNS_DEEP_STUBS);
    when(database.getStorage()).thenReturn(storage);
    when(database.getName()).thenReturn("testdb");
    when(database.getMetadata().getImmutableSchemaSnapshot().getClasses())
        .thenReturn(Collections.singleton(clazz));
    when(database.getMetadata().getIndexManagerInternal().getIndexes(database))
        .thenAnswer(invocation -> Collections.singleton(index));
    when(clazz.getName()).thenReturn("Customer");
    when(clazz.getIndexes()).thenReturn(Collections.singleton(index));
    when(clazz.getClusterIds()).thenReturn(new int[] {3, -1, 4});
    when(index.getName()).thenReturn("Customer.search");
    when(index.getInternal().getFileSize()).thenReturn(100L);
    when(index.getInternal().size()).thenReturn(5L);
    when(storage.getClusterFileSizeById(3)).thenReturn(200L);
    when(storage.getClusterRecordsSizeById(3)).thenReturn(120L);
    when(database.getClusterNameById(3)).thenReturn("customer_3");
    when(database.countClusterElements(3)).thenReturn(3L);
    when(storage.getClusterFileSizeById(4)).thenReturn(300L);
    when(storage.getClusterRecordsSizeById(4)).thenReturn(180L);
    when(database.getClusterNameById(4)).thenReturn("customer_4");
    when(database.countClusterElements(4)).thenReturn(2L);
    when(database.countClass("Customer")).thenReturn(5L);
    when(storage.getSize()).thenReturn(999L);
    when(storage.countRecords()).thenReturn(10L);

    DatabaseSize snapshot = ODatabaseSizeCalculator.calculateSize(database);
    assertMetrics(snapshot, "testdb", 999, 600, 10);
    assertEquals(100L, snapshot.getIndexSize());
    assertEquals(0L, snapshot.getLuceneIndexSize());
    assertEquals(5L, snapshot.getIndexEntryCount());
    assertEquals(0L, snapshot.getLuceneIndexEntryCount());
    assertEquals(1, snapshot.getClasses().size());
    ClassSize classSize = snapshot.getClasses().get(0);
    assertMetrics(classSize, "Customer", 300, 600, 5);
    assertEquals(1, classSize.getIndexes().size());
    assertMetrics(classSize.getIndexes().get(0), "Customer.search", 0, 100, 5);
    assertEquals(2, classSize.getClusters().size());
    assertMetrics(classSize.getClusters().get(0), "customer_3", 120, 200, 3);
    assertMetrics(classSize.getClusters().get(1), "customer_4", 180, 300, 2);
    verify(storage, never()).getClusterFileSizeById(-1);

    OCommandContext context = mock(OCommandContext.class);
    when(context.getDatabase()).thenReturn(database);
    for (int options = 0; options < 8; options++) {
      ODBSizeStatement statement = new ODBSizeStatement(-1);
      statement.classes = (options & 1) != 0;
      statement.indexes = (options & 2) != 0;
      statement.clusters = (options & 4) != 0;
      try (OResultSet results = statement.executeSimple(context)) {
        if (statement.indexes) {
          assertRow(results.next(), "Customer", "index", classSize.getIndexes().get(0));
        }
        if (statement.clusters) {
          for (SizeMetrics cluster : classSize.getClusters()) {
            assertRow(results.next(), "Customer", "cluster", cluster);
          }
        }
        if (statement.classes) {
          assertRow(results.next(), "Customer", "class", classSize);
        }
        assertRow(results.next(), null, "database", snapshot);
        assertFalse(results.hasNext());
      }
    }
  }

  private static void assertMetrics(
      SizeMetrics metrics, String name, long recordSize, long fileSize, long count) {
    assertEquals(name, metrics.getName());
    assertEquals(recordSize, metrics.getRecordSize());
    assertEquals(fileSize, metrics.getFileSize());
    assertEquals(count, metrics.getCount());
  }

  private static void assertRow(OResult row, String clazz, String type, SizeMetrics metrics) {
    assertEquals(
        new HashSet<>(Arrays.asList("class", "name", "type", "record_size", "file_size", "count")),
        row.getPropertyNames());
    assertEquals(clazz, row.getProperty("class"));
    assertEquals(type, row.getProperty("type"));
    assertEquals(metrics.getName(), row.getProperty("name"));
    assertEquals(Long.valueOf(metrics.getRecordSize()), row.getProperty("record_size"));
    assertEquals(Long.valueOf(metrics.getFileSize()), row.getProperty("file_size"));
    assertEquals(Long.valueOf(metrics.getCount()), row.getProperty("count"));
  }
}
