/*
 *
 *  *  Copyright 2010-2016 OrientDB LTD (http://orientdb.com)
 *  *
 *  *  Licensed under the Apache License, Version 2.0 (the "License");
 *  *  you may not use this file except in compliance with the License.
 *  *  You may obtain a copy of the License at
 *  *
 *  *       http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  *  Unless required by applicable law or agreed to in writing, software
 *  *  distributed under the License is distributed on an "AS IS" BASIS,
 *  *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  *  See the License for the specific language governing permissions and
 *  *  limitations under the License.
 *  *
 *  * For more information: http://orientdb.com
 *
 */

package com.orientechnologies.orient.server.handler;

import com.orientechnologies.common.directmemory.ODirectMemoryAllocator;
import com.orientechnologies.common.directmemory.ODirectMemoryAllocatorMXBean;
import com.orientechnologies.common.exception.OException;
import com.orientechnologies.common.log.OLogManager;
import com.orientechnologies.orient.core.OConstants;
import com.orientechnologies.orient.core.Orient;
import com.orientechnologies.orient.core.db.ODatabaseInternal;
import com.orientechnologies.orient.core.db.ODatabaseLifecycleListenerAbstract;
import com.orientechnologies.orient.core.engine.OEngine;
import com.orientechnologies.orient.core.engine.local.OEngineLocalPaginated;
import com.orientechnologies.orient.core.exception.OConfigurationException;
import com.orientechnologies.orient.core.storage.cache.OReadCache;
import com.orientechnologies.orient.core.storage.cache.OReadCacheMXBean;
import com.orientechnologies.orient.server.OServer;
import com.orientechnologies.orient.server.config.OServerParameterConfiguration;
import com.orientechnologies.orient.server.plugin.OServerPluginAbstract;

import javax.management.MBeanServer;
import javax.management.ObjectName;
import java.lang.management.ManagementFactory;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class OJMXPlugin extends OServerPluginAbstract {
  private ObjectName onProfiler;
  private ObjectName onReadCache;
  private ObjectName onDirectMemoryAllocator;
  private boolean profilerManaged;

  private final MBeanServer mBeanServer;
  private DatabaseBeanManager databaseBeanManager;

  public OJMXPlugin() {
    this(ManagementFactory.getPlatformMBeanServer());
  }

  OJMXPlugin(MBeanServer mBeanServer) {
    this.mBeanServer = mBeanServer;
  }

  @Override
  public void config(final OServer oServer, final OServerParameterConfiguration[] iParams) {
    for (OServerParameterConfiguration param : iParams) {
      if (param.name.equalsIgnoreCase("enabled")) {
        if (!Boolean.parseBoolean(param.value)) {
          enabled = false;
          return;
        }
      } else if (param.name.equalsIgnoreCase("profilerManaged"))
        profilerManaged = Boolean.parseBoolean(param.value);
    }

    databaseBeanManager = new DatabaseBeanManager(oServer);

    OLogManager.instance()
            .info(this, "JMX plugin installed and active: profilerManaged=%s", profilerManaged);

    try {
      if (profilerManaged) {
        // REGISTER THE PROFILER
        onProfiler = new ObjectName("com.orientechnologies:name=Profiler");
        if (mBeanServer.isRegistered(onProfiler)) mBeanServer.unregisterMBean(onProfiler);
        mBeanServer.registerMBean(Orient.instance().getProfiler(), onProfiler);
      }

      // REGISTER THE READ CACHE
      OEngine engine = Orient.instance().getEngine(OEngineLocalPaginated.NAME);
      if (engine instanceof OEngineLocalPaginated) {
        OEngineLocalPaginated localEngine = (OEngineLocalPaginated) engine;
        OReadCache readCache = localEngine.getReadCache();
        if (readCache instanceof OReadCacheMXBean) {
          onReadCache = new ObjectName("com.orientechnologies:type=ReadCache");
          if (mBeanServer.isRegistered(onReadCache)) mBeanServer.unregisterMBean(onReadCache);
          mBeanServer.registerMBean((OReadCacheMXBean) readCache, onReadCache);
          OLogManager.instance().info(this, "OrientDB Disk Cache MBean registered successfully");
        }
      }

      // REGISTER THE DIRECT MEMORY ALLOCATOR
      ODirectMemoryAllocatorMXBean directMemoryAllocator = ODirectMemoryAllocator.instance();
      onDirectMemoryAllocator = new ObjectName("com.orientechnologies:type=DirectMemoryAllocator");
      if (mBeanServer.isRegistered(onDirectMemoryAllocator))
        mBeanServer.unregisterMBean(onDirectMemoryAllocator);
      mBeanServer.registerMBean(directMemoryAllocator, onDirectMemoryAllocator);
      OLogManager.instance()
              .info(this, "OrientDB Direct Memory Allocator MBean registered successfully");

    } catch (Exception e) {
      throw OException.wrapException(
              new OConfigurationException("Cannot initialize JMX server"), e);
    }
  }

  @Override
  public void startup() {
    if (!enabled) return;
    try {
      databaseBeanManager.start();
    } catch (Exception e) {
      shutdown();
      throw OException.wrapException(
              new OConfigurationException("Cannot initialize database size MBeans"), e);
    }
  }

  /*
   * (non-Javadoc)
   *
   * @see com.orientechnologies.orient.server.handler.OServerHandlerAbstract#shutdown()
   */
  @Override
  public void shutdown() {
    if (databaseBeanManager != null) databaseBeanManager.stop();
    try {
      if (onProfiler != null)
        if (mBeanServer.isRegistered(onProfiler)) mBeanServer.unregisterMBean(onProfiler);

      // Unregister the read cache MBean
      if (onReadCache != null) {
        if (mBeanServer.isRegistered(onReadCache)) {
          mBeanServer.unregisterMBean(onReadCache);
          OLogManager.instance().info(this, "OrientDB Disk Cache MBean unregistered successfully");
        }
      }

      // Unregister the direct memory allocator MBean
      if (onDirectMemoryAllocator != null) {
        if (mBeanServer.isRegistered(onDirectMemoryAllocator)) {
          mBeanServer.unregisterMBean(onDirectMemoryAllocator);
          OLogManager.instance()
                  .info(this, "OrientDB Direct Memory Allocator MBean unregistered successfully");
        }
      }

    } catch (Exception e) {
      OLogManager.instance()
              .error(this, "OrientDB Server v" + OConstants.getVersion() + " unregisterMBean error", e);
    }
  }

  @Override
  public String getName() {
    return "jmx";
  }

  @SuppressWarnings("rawtypes")
  private final class DatabaseBeanManager extends ODatabaseLifecycleListenerAbstract {
    private final OServer server;
    private final Map<String, ObjectName> databaseBeans = new HashMap<>();
    // Drop callbacks run before physical deletion. Ignore opens and stale startup discovery until
    // a subsequent create callback confirms that this name belongs to a new database.
    private final Set<String> droppedDatabases = new HashSet<>();
    private boolean running;

    private DatabaseBeanManager(OServer server) {
      this.server = server;
    }

    @Override
    public synchronized void onCreate(ODatabaseInternal database) {
      if (belongsToServer(database)) {
        droppedDatabases.remove(database.getName());
        registerDatabaseSizeBean(database.getName());
      }
    }

    @Override
    public synchronized void onOpen(ODatabaseInternal database) {
      if (belongsToServer(database)) {
        registerDatabaseSizeBean(database.getName());
      }
    }

    @Override
    public synchronized void onDrop(ODatabaseInternal database) {
      if (belongsToServer(database)) {
        if (!running) return;
        droppedDatabases.add(database.getName());
        unregisterDatabaseBean(database.getName());
      }
    }

    private void start() {
      synchronized (this) {
        if (running) return;
        running = true;
        Orient.instance().addDbLifecycleListener(this);
      }
      // Discover outside the manager lock: opening/creating a database may hold database locks
      // while invoking our lifecycle callbacks.
      // Install the listener first so databases created during discovery are included too.
      for (String name : server.listDatabases()) {
        registerDatabaseSizeBean(name);
      }
    }

    private synchronized void stop() {
      running = false;
      for (String name : new HashSet<>(databaseBeans.keySet())) {
        unregisterDatabaseBean(name);
      }
      droppedDatabases.clear();
      Orient.instance().removeDbLifecycleListener(this);
    }

    /* Check this DB originates from the same server instance */
    private boolean belongsToServer(ODatabaseInternal database) {
      return database.getSharedContext() != null
              && database.getSharedContext().getOrientDB() == server.getDatabases();
    }

    private synchronized void registerDatabaseSizeBean(String name) {
      if (!running
              || droppedDatabases.contains(name)
              || databaseBeans.containsKey(name)) return;
      try {
        ObjectName objectName =
                new ObjectName(
                        "com.orientechnologies:type=DatabaseSize,name=" + ObjectName.quote(name));
        mBeanServer.registerMBean(new ODatabaseSize(server, name), objectName);
        databaseBeans.put(name, objectName);
      } catch (Exception e) {
        OLogManager.instance().error(this, "Cannot register database size MBean for %s", e, name);
      }
    }

    private synchronized void unregisterDatabaseBean(String name) {
      ObjectName objectName = databaseBeans.get(name);
      if (objectName == null) return;
      try {
        if (mBeanServer.isRegistered(objectName)) mBeanServer.unregisterMBean(objectName);
        databaseBeans.remove(name);
      } catch (Exception e) {
        OLogManager.instance().error(this, "Cannot unregister database size MBean for %s", e, name);
      }
    }
  }
}
