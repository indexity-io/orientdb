package com.orientechnologies.orient.server.handler;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

import com.orientechnologies.orient.core.db.ODatabaseDocumentInternal;
import com.orientechnologies.orient.core.db.ODatabaseRecordThreadLocal;
import com.orientechnologies.orient.server.OServer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Test;

public class ODatabaseSizeTest {
  @Test
  public void testCachesAllAttributesUntilThirtySecondsAfterCalculation() {
    OServer server = mock(OServer.class);
    ODatabaseDocumentInternal session = session();
    AtomicLong time = new AtomicLong();
    when(server.openDatabase("test"))
        .thenAnswer(
            invocation -> {
              time.addAndGet(TimeUnit.SECONDS.toNanos(20));
              return session;
            });
    when(session.getStorage().countRecords()).thenReturn(5L, 10L);
    ODatabaseSize bean = new ODatabaseSize(server, "test", time::get);
    assertEquals("test", bean.getName());
    verify(server, never()).openDatabase("test");
    assertEquals(5L, bean.getRecordCount());
    assertTrue(bean.getClasses().isEmpty());
    assertEquals(0L, bean.getRecordSize());
    assertEquals(0L, bean.getFileSize());
    assertEquals(0L, bean.getIndexSize());
    assertEquals(0L, bean.getLuceneIndexSize());
    assertEquals(0L, bean.getIndexEntryCount());
    assertEquals(0L, bean.getLuceneIndexEntryCount());
    time.set(TimeUnit.SECONDS.toNanos(50) - 1);
    assertEquals(5L, bean.getRecordCount());
    verify(server).openDatabase("test");
    time.incrementAndGet();
    assertEquals(10L, bean.getRecordCount());
    verify(server, times(2)).openDatabase("test");
    verify(session, times(2)).close();
  }

  @Test
  public void testConcurrentReadsShareOneCalculation() throws Exception {
    OServer server = mock(OServer.class);
    ODatabaseDocumentInternal session = session();
    CountDownLatch loading = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    when(server.openDatabase("test"))
        .thenAnswer(
            invocation -> {
              loading.countDown();
              assertTrue(release.await(5, TimeUnit.SECONDS));
              return session;
            });
    when(session.getStorage().countRecords()).thenReturn(5L);
    ODatabaseSize bean = new ODatabaseSize(server, "test");
    ExecutorService executor = Executors.newFixedThreadPool(4);
    try {
      List<Future<Long>> reads = new ArrayList<>();
      for (int i = 0; i < 4; i++) reads.add(executor.submit(bean::getRecordCount));
      assertTrue(loading.await(5, TimeUnit.SECONDS));
      release.countDown();
      for (Future<Long> read : reads) assertEquals(Long.valueOf(5), read.get(5, TimeUnit.SECONDS));
      verify(server).openDatabase("test");
      verify(session).close();
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testFailedRefreshCanBeRetried() {
    OServer server = mock(OServer.class);
    ODatabaseDocumentInternal session = session();
    RuntimeException failure = new IllegalStateException("Database unavailable");
    when(server.openDatabase("test")).thenReturn(session).thenThrow(failure).thenReturn(session);
    when(session.getStorage().countRecords()).thenReturn(5L, 10L);
    AtomicLong time = new AtomicLong();
    ODatabaseSize bean = new ODatabaseSize(server, "test", time::get);
    assertEquals(5L, bean.getRecordCount());
    time.set(TimeUnit.SECONDS.toNanos(30));
    try {
      bean.getRecordCount();
      fail("Expected refresh failure");
    } catch (RuntimeException e) {
      assertSame(failure, e);
    }
    assertEquals(10L, bean.getRecordCount());
    assertEquals(10L, bean.getRecordCount());
    verify(server, times(3)).openDatabase("test");
    verify(session, times(2)).close();
  }

  private ODatabaseDocumentInternal session() {
    ODatabaseDocumentInternal session = mock(ODatabaseDocumentInternal.class, RETURNS_DEEP_STUBS);
    when(session.getMetadata().getImmutableSchemaSnapshot().getClasses())
        .thenReturn(Collections.emptySet());
    when(session.getMetadata().getIndexManagerInternal().getIndexes(session))
        .thenReturn(Collections.emptyList());
    return session;
  }

  @Test
  public void testClosesSessionAndRestoresThreadLocalOnCalculationFailure() {
    OServer server = mock(OServer.class);
    ODatabaseDocumentInternal session = mock(ODatabaseDocumentInternal.class);
    ODatabaseDocumentInternal previous = mock(ODatabaseDocumentInternal.class);
    ODatabaseRecordThreadLocal threadLocal = ODatabaseRecordThreadLocal.instance();
    ODatabaseDocumentInternal original = threadLocal.getIfDefined();
    RuntimeException failure = new IllegalStateException("Database unavailable");
    when(server.openDatabase("test"))
        .thenAnswer(
            invocation -> {
              threadLocal.set(session);
              return session;
            });
    when(session.getStorage()).thenThrow(failure);
    try {
      threadLocal.set(previous);
      try {
        new ODatabaseSize(server, "test").getRecordCount();
        fail("Expected calculation failure");
      } catch (RuntimeException e) {
        assertSame(failure, e);
      }
      verify(session).close();
      assertSame(previous, threadLocal.getIfDefined());
    } finally {
      if (original == null) threadLocal.remove();
      else threadLocal.set(original);
    }
  }

  @Test
  public void testRestoresEmptyThreadLocalOnOpenFailure() {
    OServer server = mock(OServer.class);
    ODatabaseRecordThreadLocal threadLocal = ODatabaseRecordThreadLocal.instance();
    ODatabaseDocumentInternal original = threadLocal.getIfDefined();
    RuntimeException failure = new IllegalStateException("Database dropped");
    when(server.openDatabase("test"))
        .thenAnswer(
            invocation -> {
              threadLocal.set(mock(ODatabaseDocumentInternal.class));
              throw failure;
            });
    try {
      threadLocal.remove();
      try {
        new ODatabaseSize(server, "test").getRecordCount();
        fail("Expected open failure");
      } catch (RuntimeException e) {
        assertSame(failure, e);
      }
      assertNull(threadLocal.getIfDefined());
    } finally {
      if (original == null) threadLocal.remove();
      else threadLocal.set(original);
    }
  }
}
