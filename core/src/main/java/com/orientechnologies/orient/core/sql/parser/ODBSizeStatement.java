package com.orientechnologies.orient.core.sql.parser;

import com.orientechnologies.common.exception.OException;
import com.orientechnologies.orient.core.command.OCommandContext;
import com.orientechnologies.orient.core.db.ODatabaseDocumentInternal;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.ClassSize;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.DatabaseSize;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.SizeMetrics;
import com.orientechnologies.orient.core.exception.OCommandExecutionException;
import com.orientechnologies.orient.core.sql.executor.OInternalResultSet;
import com.orientechnologies.orient.core.sql.executor.OResultInternal;
import com.orientechnologies.orient.core.sql.executor.OResultSet;
import java.util.Map;

public class ODBSizeStatement extends OSimpleExecStatement {

  public boolean indexes = false;
  public boolean classes = false;
  public boolean clusters = false;

  public ODBSizeStatement(int id) {
    super(id);
  }

  public ODBSizeStatement(OrientSql p, int id) {
    super(p, id);
  }

  @Override
  public boolean isIdempotent() {
    return true;
  }

  @Override
  public void toString(Map<Object, Object> params, StringBuilder builder) {
    toGenericStatement(builder);
  }

  @Override
  public void toGenericStatement(StringBuilder builder) {
    builder.append("DB SIZE");
    if (classes) {
      builder.append(" -classes");
    }
    if (indexes) {
      builder.append(" -indexes");
    }
    if (clusters) {
      builder.append(" -clusters");
    }
  }

  @Override
  public OResultSet executeSimple(OCommandContext ctx) {
    final ODatabaseDocumentInternal database = (ODatabaseDocumentInternal) ctx.getDatabase();
    try {
      return toResultSet(ODatabaseSizeCalculator.calculateSize(database));
    } catch (Exception x) {
      throw OException.wrapException(new OCommandExecutionException("Cannot execute DB SIZE"), x);
    }
  }

  private OResultSet toResultSet(DatabaseSize size) {
    OInternalResultSet rs = new OInternalResultSet();
    for (ClassSize clazz : size.getClasses()) {
      if (indexes) {
        for (SizeMetrics index : clazz.getIndexes()) {
          addRow(rs, clazz.getName(), "index", index);
        }
      }
      if (clusters) {
        for (SizeMetrics cluster : clazz.getClusters()) {
          addRow(rs, clazz.getName(), "cluster", cluster);
        }
      }
      if (classes) {
        addRow(rs, clazz.getName(), "class", clazz);
      }
    }
    addRow(rs, null, "database", size);
    return rs;
  }

  private static void addRow(
      OInternalResultSet rs, String clazz, String type, SizeMetrics metrics) {
    OResultInternal row = new OResultInternal();

    row.setProperty("class", clazz);
    row.setProperty("name", metrics.getName());
    row.setProperty("type", type);
    row.setProperty("record_size", metrics.getRecordSize());
    row.setProperty("file_size", metrics.getFileSize());
    row.setProperty("count", metrics.getCount());

    rs.add(row);
  }
}
/* JavaCC - OriginalChecksum=c8ab1b0172e8cdbea2078efe2c629e6a (do not edit this line) */
