package com.orientechnologies.orient.core.db;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.DatabaseSize;
import com.orientechnologies.orient.core.index.OIndex;
import com.orientechnologies.orient.core.metadata.schema.OClass;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import org.junit.Test;

public class ODatabaseSizeCalculatorTest {
  @Test
  public void testIndexTotalsIncludeStandaloneIndexesAndCountInheritedIndexesOnce() {
    ODatabaseDocumentInternal database = mock(ODatabaseDocumentInternal.class, RETURNS_DEEP_STUBS);
    OIndex regular = index("regular", "SBTREE", 100, 5);
    OIndex lucene = index("search", "LUCENE", 200, 10);
    OIndex standaloneLucene = index("standaloneSearch", "lucene", 300, 15);
    OIndex standalone = index("standalone", "HASH_INDEX", 400, 20);
    when(database.getMetadata().getIndexManagerInternal().getIndexes(database))
        .thenAnswer(invocation -> Arrays.asList(regular, lucene, standaloneLucene, standalone));
    OClass parent = mock(OClass.class);
    OClass child = mock(OClass.class);
    when(parent.getName()).thenReturn("Parent");
    when(child.getName()).thenReturn("Child");
    for (OClass clazz : Arrays.asList(parent, child)) {
      when(clazz.getIndexes()).thenReturn(new HashSet<>(Arrays.asList(regular, lucene)));
      when(clazz.getClusterIds()).thenReturn(new int[0]);
    }
    when(database.getMetadata().getImmutableSchemaSnapshot().getClasses())
        .thenReturn(new HashSet<>(Arrays.asList(parent, child)));

    DatabaseSize size = ODatabaseSizeCalculator.calculateSize(database);
    assertEquals(1000L, size.getIndexSize());
    assertEquals(500L, size.getLuceneIndexSize());
    assertEquals(50L, size.getIndexEntryCount());
    assertEquals(25L, size.getLuceneIndexEntryCount());
    assertEquals(2, size.getClasses().size());
    // Inherited index metrics are collected once and reused for each class.
    verify(regular.getInternal()).getFileSize();
    verify(lucene.getInternal()).getFileSize();
    verify(regular.getInternal()).size();
    verify(lucene.getInternal()).size();
  }

  @Test
  public void testDatabaseWithoutIndexes() {
    ODatabaseDocumentInternal database = mock(ODatabaseDocumentInternal.class, RETURNS_DEEP_STUBS);
    when(database.getMetadata().getIndexManagerInternal().getIndexes(database))
        .thenReturn(Collections.emptyList());
    when(database.getMetadata().getImmutableSchemaSnapshot().getClasses())
        .thenReturn(Collections.emptySet());

    DatabaseSize size = ODatabaseSizeCalculator.calculateSize(database);
    assertEquals(0L, size.getIndexSize());
    assertEquals(0L, size.getLuceneIndexSize());
    assertEquals(0L, size.getIndexEntryCount());
    assertEquals(0L, size.getLuceneIndexEntryCount());
  }

  private OIndex index(String name, String algorithm, long fileSize, long entryCount) {
    OIndex index = mock(OIndex.class, RETURNS_DEEP_STUBS);
    when(index.getName()).thenReturn(name);
    when(index.getAlgorithm()).thenReturn(algorithm);
    when(index.getInternal().getFileSize()).thenReturn(fileSize);
    when(index.getInternal().size()).thenReturn(entryCount);
    return index;
  }
}
