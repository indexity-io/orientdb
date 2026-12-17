package com.orientechnologies.orient.server.handler;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

import com.orientechnologies.orient.core.Orient;
import com.orientechnologies.orient.core.config.OGlobalConfiguration;
import com.orientechnologies.orient.core.db.ODatabaseDocumentInternal;
import com.orientechnologies.orient.core.db.ODatabaseLifecycleListener;
import com.orientechnologies.orient.core.db.ODatabaseRecordThreadLocal;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator;
import com.orientechnologies.orient.core.db.ODatabaseSizeCalculator.DatabaseSize;
import com.orientechnologies.orient.core.db.ODatabaseType;
import com.orientechnologies.orient.core.db.OrientDBConfig;
import com.orientechnologies.orient.core.db.OrientDBInternal;
import com.orientechnologies.orient.core.index.OIndex;
import com.orientechnologies.orient.core.sql.executor.OResultSet;
import com.orientechnologies.orient.server.OServer;
import com.orientechnologies.orient.server.config.OServerParameterConfiguration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import javax.management.MBeanAttributeInfo;
import javax.management.MBeanServer;
import javax.management.MBeanServerFactory;
import javax.management.ObjectName;
import javax.management.openmbean.CompositeData;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class OJMXPluginTest {
  private OrientDBInternal databases;
  private OServer server;
  private MBeanServer mbeans;
  private OJMXPlugin plugin;

  @Before
  public void setup() {
    databases =
        OrientDBInternal.embedded(
            "",
            OrientDBConfig.builder().addConfig(OGlobalConfiguration.DISK_CACHE_SIZE, 16).build());
    server = mock(OServer.class);
    when(server.getDatabases()).thenReturn(databases);
    when(server.listDatabases()).thenAnswer(invocation -> databases.listDatabases(null, null));
    when(server.openDatabase(anyString()))
        .thenAnswer(
            invocation -> databases.openNoAuthorization((String) invocation.getArguments()[0]));
    mbeans = MBeanServerFactory.newMBeanServer();
    plugin = new OJMXPlugin(mbeans);
  }

  @After
  public void teardown() {
    plugin.shutdown();
    databases.close();
    ODatabaseRecordThreadLocal.instance().remove();
  }

  @Test
  public void testDatabaseLifecycleAndMetrics() throws Exception {
    create("existing");
    List<ODatabaseLifecycleListener> originalListeners = listeners();
    start();
    plugin.startup();
    assertTrue(mbeans.isRegistered(name("existing")));
    assertEquals(
        1,
        mbeans
            .queryNames(new ObjectName("com.orientechnologies:type=DatabaseSize,*"), null)
            .size());

    try (ODatabaseDocumentInternal database = databases.openNoAuthorization("existing")) {
      database.command("create class Customer clusters 1").close();
      database.command("create property Customer.name STRING").close();
      database.command("create index Customer.name on Customer (name) NOTUNIQUE").close();
      database.command("insert into Customer set name = 'Alice'").close();
      database.command("insert into Customer set name = 'Bob'").close();
      DatabaseSize size = ODatabaseSizeCalculator.calculateSize(database);
      assertSame(database, ODatabaseRecordThreadLocal.instance().getIfDefined());
      for (String property :
          new String[] {
            "name",
            "recordSize",
            "fileSize",
            "count",
            "luceneIndexSize",
            "indexSize",
            "luceneIndexEntryCount",
            "indexEntryCount"
          }) {
        String attributeName =
            "count".equals(property)
                ? "RecordCount"
                : Character.toUpperCase(property.charAt(0)) + property.substring(1);
        MBeanAttributeInfo attribute =
            Arrays.stream(mbeans.getMBeanInfo(name("existing")).getAttributes())
                .filter(info -> attributeName.equals(info.getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing attribute " + attributeName));
        assertTrue(attribute.isReadable());
        assertFalse(attribute.isWritable());
        assertEquals("name".equals(property) ? "java.lang.String" : "long", attribute.getType());
        String getterName =
            "get" + Character.toUpperCase(property.charAt(0)) + property.substring(1);
        assertEquals(
            size.getClass().getMethod(getterName).invoke(size),
            mbeans.getAttribute(name("existing"), attributeName));
        assertSame(database, ODatabaseRecordThreadLocal.instance().getIfDefined());
      }
      assertEquals("existing", size.getName());
      assertEquals(0L, size.getLuceneIndexSize());
      assertEquals(0L, size.getLuceneIndexEntryCount());
      long expectedIndexSize = 0;
      long expectedIndexEntryCount = 0;
      for (OIndex registeredIndex :
          database.getMetadata().getIndexManagerInternal().getIndexes(database)) {
        expectedIndexSize += registeredIndex.getInternal().getFileSize();
        expectedIndexEntryCount += registeredIndex.getInternal().size();
      }
      assertEquals(expectedIndexSize, size.getIndexSize());
      assertEquals(expectedIndexEntryCount, size.getIndexEntryCount());
      assertTrue(size.getCount() >= 2);
      CompositeData[] classes = (CompositeData[]) mbeans.getAttribute(name("existing"), "Classes");
      assertEquals(size.getClasses().size(), classes.length);
      assertSame(database, ODatabaseRecordThreadLocal.instance().getIfDefined());
      CompositeData customer = find(classes, "Customer");
      assertEquals(2L, customer.get("count"));
      CompositeData index = find((CompositeData[]) customer.get("indexes"), "Customer.name");
      assertEquals(2L, index.get("count"));
      assertEquals(0L, index.get("recordSize"));
      CompositeData[] clusters = (CompositeData[]) customer.get("clusters");
      assertEquals(1, clusters.length);
      assertEquals(2L, clusters[0].get("count"));
      assertEquals(
          (Long) index.get("fileSize") + (Long) clusters[0].get("fileSize"),
          customer.get("fileSize"));
      try (OResultSet rows = database.command("db size")) {
        assertEquals(rows.next().getProperty("record_size"), Long.valueOf(size.getRecordSize()));
      }
    }
    assertTrue(mbeans.isRegistered(name("existing")));
    ODatabaseRecordThreadLocal.instance().remove();
    mbeans.getAttribute(name("existing"), "RecordCount");
    assertNull(ODatabaseRecordThreadLocal.instance().getIfDefined());

    create("created");
    assertTrue(mbeans.isRegistered(name("created")));
    databases.drop("created", null, null);
    assertFalse(mbeans.isRegistered(name("created")));
    create("created");
    assertTrue(mbeans.isRegistered(name("created")));
    List<ODatabaseLifecycleListener> addedListeners = listeners();
    addedListeners.removeAll(originalListeners);
    ODatabaseDocumentInternal staleSession = databases.openNoAuthorization("existing");
    plugin.shutdown();
    for (ODatabaseLifecycleListener listener : addedListeners) {
      listener.onOpen(staleSession);
      listener.onCreate(staleSession);
      listener.onDrop(staleSession);
    }
    staleSession.close();
    assertTrue(
        mbeans
            .queryNames(new ObjectName("com.orientechnologies:type=DatabaseSize,*"), null)
            .isEmpty());
    assertEquals(originalListeners, listeners());
    create("after_shutdown");
    assertFalse(mbeans.isRegistered(name("after_shutdown")));
  }

  @Test
  public void testIgnoresOtherDatabaseContexts() throws Exception {
    create("shared");
    start();
    try (OrientDBInternal other = OrientDBInternal.embedded("", OrientDBConfig.defaultConfig())) {
      other.create("shared", null, null, ODatabaseType.MEMORY);
      other.create("foreign", null, null, ODatabaseType.MEMORY);
      assertFalse(mbeans.isRegistered(name("foreign")));
      other.drop("shared", null, null);
      assertTrue(mbeans.isRegistered(name("shared")));
    }
  }

  @Test
  public void testDisabledPlugin() throws Exception {
    create("existing");
    List<ODatabaseLifecycleListener> originalListeners = listeners();
    plugin.config(
        server,
        new OServerParameterConfiguration[] {
          new OServerParameterConfiguration("enabled", "false")
        });
    plugin.startup();
    create("created");
    assertFalse(mbeans.isRegistered(name("existing")));
    assertFalse(mbeans.isRegistered(name("created")));
    assertEquals(originalListeners, listeners());
  }

  @Test
  public void testDropDuringStartupDiscovery() throws Exception {
    create("dropped");
    when(server.listDatabases())
        .thenAnswer(
            invocation -> {
              Set<String> discovered = databases.listDatabases(null, null);
              databases.drop("dropped", null, null);
              return discovered;
            });
    start();
    assertFalse(mbeans.isRegistered(name("dropped")));
    create("dropped");
    assertTrue(mbeans.isRegistered(name("dropped")));
  }

  @Test
  public void testQuotesDatabaseNames() throws Exception {
    String databaseName = "database,with=\"special*?characters";
    when(server.listDatabases()).thenReturn(Collections.singleton(databaseName));
    start();
    ObjectName objectName = name(databaseName);
    assertFalse(objectName.isPattern());
    assertTrue(mbeans.isRegistered(objectName));
    assertEquals(databaseName, ObjectName.unquote(objectName.getKeyProperty("name")));
    plugin.shutdown();
    assertFalse(mbeans.isRegistered(objectName));
  }

  private void start() {
    plugin.config(server, new OServerParameterConfiguration[0]);
    plugin.startup();
  }

  private void create(String name) {
    databases.create(name, null, null, ODatabaseType.MEMORY);
  }

  private ObjectName name(String database) throws Exception {
    return new ObjectName(
        "com.orientechnologies:type=DatabaseSize,name=" + ObjectName.quote(database));
  }

  private List<ODatabaseLifecycleListener> listeners() {
    List<ODatabaseLifecycleListener> result = new ArrayList<>();
    Iterator<ODatabaseLifecycleListener> iterator = Orient.instance().getDbLifecycleListeners();
    while (iterator.hasNext()) result.add(iterator.next());
    return result;
  }

  private CompositeData find(CompositeData[] metrics, String name) {
    for (CompositeData metric : metrics) {
      if (name.equals(metric.get("name"))) return metric;
    }
    throw new AssertionError("Missing metrics for " + name);
  }
}
