/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.service.deploy.worker.storage

import java.io.IOException
import java.nio.file.{Files, Paths}
import java.util.concurrent.ConcurrentHashMap

import scala.collection.JavaConverters._

import io.netty.buffer.Unpooled
import org.apache.hadoop.fs.{FSDataOutputStream, Path, RawLocalFileSystem}
import org.apache.hadoop.util.Progressable
import org.mockito.{Mockito, MockitoSugar}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf._
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskFileInfo, MemoryFileInfo}
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionSplitMode, PartitionType, StorageInfo}
import org.apache.celeborn.common.unsafe.Platform
import org.apache.celeborn.common.util.{CelebornExitKind, JavaUtils}
import org.apache.celeborn.service.deploy.worker.WorkerSource
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager

/** What happens to the files in memory when the worker stops. */
class MemoryFileShutdownSuite extends CelebornFunSuite with MockitoSugar {

  private val shuffleKey = "app-1"

  test("files in memory move to DFS during a graceful shutdown and are served after the restart") {
    withConf() { conf =>
      val written = withManager(conf) { manager =>
        (0 until 8).map { id =>
          // The first file is empty, and the others have several chunks.
          val data = write(manager, id, batches = id * 3)
          val info = manager.getFileInfo(shuffleKey, s"$id-0-0")
          assert(info.isInstanceOf[MemoryFileInfo])
          data -> info.getReduceFileMeta.getChunkOffsets.asScala.toList
        }
      }
      withManager(conf) { manager =>
        written.zipWithIndex.foreach { case ((data, chunkOffsets), id) =>
          val info = manager.getFileInfo(shuffleKey, s"$id-0-0").asInstanceOf[DiskFileInfo]
          assert(info.isHdfs && info.isRelocated)
          assert(info.getFileLength == data.length)
          // Clients picked their chunk ranges from the offsets they got at commit.
          assert(info.getReduceFileMeta.getChunkOffsets.asScala == chunkOffsets)
          assert(read(info).sameElements(data))
        }
        assert(written.last._2.size > 3)
      }
    }
  }

  test("a file that DFS does not accept in time is given up, and the others are saved") {
    withConf(_.set(WORKER_GRACEFUL_SHUTDOWN_MEMORY_FLUSH_TIMEOUT, 8000L)) { conf =>
      val data = withManager(conf) { manager =>
        val data = (0 until 5).map(id => write(manager, id, batches = 2))
        ShutdownTestFileSystem.stuck = Some("0-0-0")
        data
      }
      ShutdownTestFileSystem.stuck = None
      withManager(conf) { manager =>
        assert(manager.getFileInfo(shuffleKey, "0-0-0") == null)
        (1 until 5).foreach { id =>
          val info = manager.getFileInfo(shuffleKey, s"$id-0-0").asInstanceOf[DiskFileInfo]
          assert(read(info).sameElements(data(id)))
        }
      }
    }
  }

  Seq("HDFS", "SSD").foreach { tier =>
    test(s"a file has all its chunk offsets when clients can first see it on $tier") {
      withConf(_.set(WORKER_STORAGE_EVICT_POLICY.key, s"MEMORY,$tier")) { conf =>
        withManager(conf) { manager =>
          // One file is smaller than a chunk, and the other one ends with a smaller chunk.
          Seq(1, 4).foreach { batches =>
            write(manager, batches, batches)
            val name = s"$batches-0-0"
            val files = manager.memoryFileInfos.get(shuffleKey)
            val memoryFile = files.get(name)
            val expected = memoryFile.getReduceFileMeta.getChunkOffsets.asScala.toList
            var visible: List[java.lang.Long] = null
            manager.memoryFileInfos.put(
              shuffleKey,
              new ConcurrentHashMap[String, MemoryFileInfo](files) {
                // From here on a lookup finds the new file.
                override def remove(name: Any, info: Any): Boolean = {
                  visible = manager.getDiskFileInfo(shuffleKey, name.toString)
                    .getReduceFileMeta.getChunkOffsets.asScala.toList
                  super.remove(name, info)
                }
              })
            manager.memoryWriters.get(memoryFile).evict(false)
            assert(visible == expected)
            val moved = manager.getDiskFileInfo(shuffleKey, name)
            assert(moved.getStorageType.name == tier)
          }
        }
      }
    }
  }

  test("a normal shutdown deletes nothing on DFS") {
    withConf() { conf =>
      var info: DiskFileInfo = null
      withManager(conf, CelebornExitKind.EXIT_IMMEDIATELY) { manager =>
        write(manager, 0, batches = 2)
        manager.memoryWriters.values().asScala.foreach(_.evict(false))
        info = manager.getFileInfo(shuffleKey, "0-0-0").asInstanceOf[DiskFileInfo]
        assert(info.isHdfs)
      }
      assert(Files.exists(Paths.get(info.getDfsPath.toUri.getPath)))
    }
  }

  private def withConf(set: CelebornConf => CelebornConf = identity)(
      run: CelebornConf => Unit): Unit = {
    val root = Files.createTempDirectory("memory-file-shutdown-").toRealPath()
    val conf = set(new CelebornConf()
      .set(ACTIVE_STORAGE_TYPES.key, "MEMORY,SSD,HDFS")
      .set(HDFS_DIR.key, root.resolve("hdfs").toUri.toString)
      .set(WORKER_STORAGE_EVICT_POLICY.key, "MEMORY,HDFS")
      // A normal shutdown only cleans up files on workers that have local disks.
      .set(WORKER_STORAGE_DIRS, Seq(s"${root.resolve("local")}:disktype=SSD"))
      .set(WORKER_DISK_MONITOR_ENABLED, false)
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(
        WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH,
        Files.createDirectory(root.resolve("db")).toString)
      .set(SHUFFLE_CHUNK_SIZE.key, "2k")
      .set("celeborn.hadoop.fs.file.impl", classOf[ShutdownTestFileSystem].getName)
      .set("celeborn.hadoop.fs.file.impl.disable.cache", "true"))
    val previousHadoopFs = StorageManager.hadoopFs
    try run(conf)
    finally {
      ShutdownTestFileSystem.stuck = None
      StorageManager.hadoopFs = previousHadoopFs
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  /** Runs a worker's storage until it is shut down. */
  private def withManager[T](
      conf: CelebornConf,
      exitKind: Int = CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)(run: StorageManager => T): T = {
    val manager = new StorageManager(conf, new WorkerSource(conf))
    manager.updateDiskInfos()
    val initialize = MemoryManager.instance() == null
    if (initialize) MemoryManager.initialize(conf, manager, null)
    try {
      try run(manager)
      finally manager.close(exitKind)
    } finally {
      if (initialize) {
        MemoryManager.instance().close()
        MemoryManager.reset()
      }
    }
  }

  /** Commits a file in memory and returns its content. */
  private def write(manager: StorageManager, id: Int, batches: Int): Array[Byte] = {
    val location =
      new PartitionLocation(id, 0, "localhost", 0, 0, 0, 0, PartitionLocation.Mode.PRIMARY)
    location.setStorageInfo(new StorageInfo(
      "",
      StorageInfo.Type.MEMORY,
      StorageInfo.MEMORY_MASK | StorageInfo.LOCAL_DISK_MASK | StorageInfo.HDFS_MASK))
    val memory = mock[MemoryManager]
    when(memory.memoryFileStorageAvailable()).thenReturn(true)
    val singleton = Mockito.mockStatic(classOf[MemoryManager])
    val writer =
      try {
        singleton.when[MemoryManager](() => MemoryManager.instance()).thenReturn(memory)
        manager.createPartitionDataWriter(
          "app",
          1,
          location,
          Long.MaxValue,
          PartitionSplitMode.HARD,
          PartitionType.REDUCE,
          rangeReadFilter = false,
          UserIdentifier("tenant", "user"),
          partitionSplitEnabled = false,
          isSegmentGranularityVisible = false)
      } finally singleton.close()
    val content = (0 until batches).map { batch =>
      val size = 700 + batch
      val bytes = Array.fill[Byte](16 + size)((id + batch).toByte)
      Seq(0, 0, batch, size).zipWithIndex.foreach { case (value, i) =>
        Platform.putInt(bytes, Platform.BYTE_ARRAY_OFFSET + 4 * i, value)
      }
      val data = Unpooled.wrappedBuffer(bytes)
      assert(writer.tryIncrementPendingWrites())
      try writer.write(data)
      finally data.release()
      bytes
    }.toArray.flatten
    assert(writer.close() == content.length)
    content
  }

  private def read(info: DiskFileInfo): Array[Byte] =
    Files.readAllBytes(Paths.get(info.getDfsPath.toUri.getPath))
}

/** Local files behind a client that stops working once it is closed, like those of HDFS and S3. */
class ShutdownTestFileSystem extends RawLocalFileSystem {
  @volatile private var closed = false

  private def checkOpen(path: Path): Unit = {
    if (closed) throw new IOException("Filesystem closed")
    while (ShutdownTestFileSystem.stuck.exists(path.getName.startsWith)) Thread.sleep(10)
  }

  override def create(
      path: Path,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable): FSDataOutputStream = {
    checkOpen(path)
    super.create(path, overwrite, bufferSize, replication, blockSize, progress)
  }

  override def append(path: Path, bufferSize: Int, progress: Progressable): FSDataOutputStream = {
    checkOpen(path)
    super.append(path, bufferSize, progress)
  }

  override def delete(path: Path, recursive: Boolean): Boolean = {
    checkOpen(path)
    super.delete(path, recursive)
  }

  override def close(): Unit = {
    closed = true
    super.close()
  }
}

object ShutdownTestFileSystem {

  /** The start of the names of files for which the file system does not answer. */
  @volatile var stuck: Option[String] = None
}
