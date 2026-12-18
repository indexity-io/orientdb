package com.orientechnologies.lucene.collections;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.*;

import com.codahale.metrics.Timer;
import com.orientechnologies.common.stream.OStream;
import com.orientechnologies.lucene.engine.OLuceneIndexEngine;
import com.orientechnologies.lucene.engine.OLuceneIndexEngineAbstract;
import com.orientechnologies.lucene.query.OLuceneQueryContext;
import com.orientechnologies.orient.core.command.OBasicCommandContext;
import com.orientechnologies.orient.core.config.OGlobalConfiguration;
import com.orientechnologies.orient.core.db.record.OIdentifiable;
import com.orientechnologies.orient.core.record.impl.ODocument;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.junit.Test;

public class OLuceneResultSetTest {

  public static final long RESULT_COUNT = 10;

  @Test
  public void testHardLimitEnforcedBeforeSoftLimit() throws Exception {
    assertLimits(2, 3, 3, false, true);
  }

  @Test
  public void testHardLimitEnforcedWhenSoftLimitNotExceeded() throws Exception {
    assertLimits(20, 3, 3, false, true);
  }

  @Test
  public void testSoftLimitOnlyWarns() throws Exception {
    assertLimits(2, 20, RESULT_COUNT, true, false);
  }

  @Test
  public void testHardLimitBoundaryDoesNotRecordExceeded() throws Exception {
    assertLimits(2, RESULT_COUNT, RESULT_COUNT, true, false);
  }

  private void assertLimits(
      long softLimit,
      long hardLimit,
      long expectedCount,
      boolean softExceeded,
      boolean hardExceeded)
      throws Exception {
    long originalSoftLimit = OGlobalConfiguration.LUCENE_RESULTS_SOFT_LIMIT.getValueAsLong();
    long originalHardLimit = OGlobalConfiguration.LUCENE_RESULTS_HARD_LIMIT.getValueAsLong();
    try {
      OGlobalConfiguration.LUCENE_RESULTS_SOFT_LIMIT.setValue(softLimit);
      OGlobalConfiguration.LUCENE_RESULTS_HARD_LIMIT.setValue(hardLimit);
      OLuceneIndexEngine engine = mock(OLuceneIndexEngine.class);
      when(engine.indexName()).thenReturn("Song.title");
      Timer timer = new Timer();
      when(engine.fetch()).thenAnswer(invocation -> timer.time());
      IndexSearcher searcher = mock(IndexSearcher.class);
      Query query = new MatchAllDocsQuery();
      ScoreDoc[] hits = new ScoreDoc[(int) RESULT_COUNT];
      for (int i = 0; i < hits.length; i++) {
        hits[i] = new ScoreDoc(i, 1);
        Document document = new Document();
        document.add(new StringField(OLuceneIndexEngineAbstract.RID, "#12:" + i, Field.Store.YES));
        when(searcher.doc(i)).thenReturn(document);
      }
      when(searcher.searchAfter(isNull(), eq(query), anyInt()))
          .thenReturn(new TopDocs(RESULT_COUNT, hits, 1));
      OBasicCommandContext context = new OBasicCommandContext();
      OLuceneResultSet resultSet =
          new OLuceneResultSet(
              engine, new OLuceneQueryContext(context, searcher, query), new ODocument());
      try (OStream<OIdentifiable> stream = resultSet.stream()) {
        List<OIdentifiable> results = stream.collect(Collectors.toList());
        assertEquals(expectedCount, results.size());
        assertEquals(RESULT_COUNT, context.getVariable("totalHits"));
        assertEquals((long) expectedCount, context.getVariable("maxReturnedHits"));
        verify(engine).recordHits(10, expectedCount);
        verify(engine, times(softExceeded ? 1 : 0)).recordSoftLimitExceeded();
        verify(engine, times(hardExceeded ? 1 : 0)).recordHardLimitExceeded();
      }
    } finally {
      OGlobalConfiguration.LUCENE_RESULTS_SOFT_LIMIT.setValue(originalSoftLimit);
      OGlobalConfiguration.LUCENE_RESULTS_HARD_LIMIT.setValue(originalHardLimit);
    }
  }
}
