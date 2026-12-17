package com.orientechnologies.orient.server.handler;

import com.orientechnologies.orient.core.db.ODatabaseDocumentInternal;
import com.orientechnologies.orient.core.db.ODatabaseRecordThreadLocal;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.ClassSize;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.DatabaseSize;
import com.orientechnologies.orient.server.OServer;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

public final class ODatabaseSize implements ODatabaseSizeMXBean {
  private static final long CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(30);

  private final OServer server;
  private final String databaseName;
  private final LongSupplier nanoTime;
  private DatabaseSize cachedSize;
  private long lastRefreshNanos;

  public ODatabaseSize(OServer server, String databaseName) {
    this(server, databaseName, System::nanoTime);
  }

  ODatabaseSize(OServer server, String databaseName, LongSupplier nanoTime) {
    this.server = server;
    this.databaseName = databaseName;
    this.nanoTime = nanoTime;
  }

  @Override
  public List<ClassSize> getClasses() {
    return getSize().getClasses();
  }

  @Override
  public String getName() {
    return databaseName;
  }

  @Override
  public long getRecordSize() {
    return getSize().getRecordSize();
  }

  @Override
  public long getFileSize() {
    return getSize().getFileSize();
  }

  @Override
  public long getRecordCount() {
    return getSize().getCount();
  }

  @Override
  public long getLuceneIndexSize() {
    return getSize().getLuceneIndexSize();
  }

  @Override
  public long getIndexSize() {
    return getSize().getIndexSize();
  }

  @Override
  public long getLuceneIndexEntryCount() {
    return getSize().getLuceneIndexEntryCount();
  }

  @Override
  public long getIndexEntryCount() {
    return getSize().getIndexEntryCount();
  }

  private synchronized DatabaseSize getSize() {
    if (cachedSize == null || nanoTime.getAsLong() - lastRefreshNanos >= CACHE_TTL_NANOS) {
      DatabaseSize size = calculateSize();
      // Start the TTL after a successful calculation, which can itself be expensive.
      lastRefreshNanos = nanoTime.getAsLong();
      cachedSize = size;
    }
    return cachedSize;
  }

  private DatabaseSize calculateSize() {
    ODatabaseRecordThreadLocal threadLocal = ODatabaseRecordThreadLocal.instance();
    ODatabaseDocumentInternal previous = threadLocal.getIfDefined();
    try (ODatabaseDocumentInternal database = server.openDatabase(databaseName)) {
      return ODatabaseSizeCalculator.calculateSize(database);
    } finally {
      if (previous == null) {
        threadLocal.remove();
      } else {
        threadLocal.set(previous);
      }
    }
  }
}
