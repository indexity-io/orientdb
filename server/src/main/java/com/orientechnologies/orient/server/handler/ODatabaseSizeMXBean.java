package com.orientechnologies.orient.server.handler;

import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.ClassSize;
import java.util.List;

/**
 * Database size metrics shared by all attributes and cached for 30 seconds. All sizes are in bytes.
 */
public interface ODatabaseSizeMXBean {
  List<ClassSize> getClasses();

  String getName();

  long getRecordSize();

  long getFileSize();

  long getRecordCount();

  long getLuceneIndexSize();

  long getIndexSize();

  long getLuceneIndexEntryCount();

  long getIndexEntryCount();
}
