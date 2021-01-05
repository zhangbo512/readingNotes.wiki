# 1.核心流程图
```
* {{{
 *                                                              +---------------------------+
 *       +-------------+                                        |       MemoryManager       |
 *       | MemConsumer |----+                                   |                           |
 *       +-------------+    |    +-------------------+          |  +---------------------+  |
 *                          +--->| TaskMemoryManager |----+     |  |OnHeapStorageMemPool |  |
 *       +-------------+    |    +-------------------+    |     |  +---------------------+  |
 *       | MemConsumer |----+                             |     |                           |
 *       +-------------+         +-------------------+    |     |  +---------------------+  |
 *                               | TaskMemoryManager |----+     |  |OffHeapStorageMemPool|  |
 *                               +-------------------+    |     |  +---------------------+  |
 *                                                        +---->|                           |
 *                                        *               |     |  +---------------------+  |
 *                                        *               |     |  |OnHeapExecMemPool    |  |
 *       +-------------+                  *               |     |  +---------------------+  |
 *       | MemConsumer |----+                             |     |                           |
 *       +-------------+    |    +-------------------+    |     |  +---------------------+  |
 *                          +--->| TaskMemoryManager |----+     |  |OffHeapExecMemPool   |  |
 *                               +-------------------+          |  +---------------------+  |
 *                                                              |                           |
 *                                                              +---------------------------+
 * }}}
```
从左到右，可以开到依赖关系：MemConsumer依赖于TaskMemoryManager，TaskMemoryManager依赖于MemoryManager。


# 2.MemoryManager
根据依赖关系，我们先从最基础的MemoryManager类开始探索。老规矩，我们先来看他的类定义：
```
/**
 * An abstract memory manager that enforces how memory is shared between execution【执行器】 and storage【存储器】.
 *
 * In this context, execution memory refers to that used for computation in shuffles, joins,
 * sorts and aggregations, while storage memory refers to that used for caching and 
 * internal data across the cluster. There exists one MemoryManager per JVM.
 */
private[spark] abstract class MemoryManager(
    conf: SparkConf,
    numCores: Int,
    onHeapStorageMemory: Long,
    onHeapExecutionMemory: Long) extends Logging
```
* execution：shuffle/join/sort/aggregation
* storage:caching/internal
* numCores:核心数
* onHeapStorageMemory：堆上的存储内存
* onHeapExecutionMemory：堆上的执行内存

# 3.常见配置信息

* maxOffHeapMemory【最大堆外内存】：spark.memory.offHeap.size
* offHeapStorageMemory：spark.memory.storageFraction*maxOffHeapMemory
* 存储/执行内存管理池
```
  @GuardedBy("this")
  protected val onHeapStorageMemoryPool = new StorageMemoryPool(this, MemoryMode.ON_HEAP)
  @GuardedBy("this")
  protected val offHeapStorageMemoryPool = new StorageMemoryPool(this, MemoryMode.OFF_HEAP)
  @GuardedBy("this")
  protected val onHeapExecutionMemoryPool = new ExecutionMemoryPool(this, MemoryMode.ON_HEAP)
  @GuardedBy("this")
  protected val offHeapExecutionMemoryPool = new ExecutionMemoryPool(this, MemoryMode.OFF_HEAP)
```
## 3.1 关于pageSize的定义
```
/**
   * The default page size, in bytes.
   *
   * If user didn't explicitly set "spark.buffer.pageSize", we figure out the default value
   * by looking at the number of cores available to the process, and the total amount of memory,
   * and then divide it by a factor of safety.
   */
  val pageSizeBytes: Long = {
    val minPageSize = 1L * 1024 * 1024   // 1MB
    val maxPageSize = 64L * minPageSize  // 64MB
    // 获取系统的可用核心数
    val cores = if (numCores > 0) numCores else Runtime.getRuntime.availableProcessors()
    // Because of rounding to next power of 2, we may have safetyFactor as 8 in worst case
    val safetyFactor = 16
    // 获取内存池的大小
    val maxTungstenMemory: Long = tungstenMemoryMode match {
      case MemoryMode.ON_HEAP => onHeapExecutionMemoryPool.poolSize
      case MemoryMode.OFF_HEAP => offHeapExecutionMemoryPool.poolSize
    }
    val size = ByteArrayMethods.nextPowerOf2(maxTungstenMemory / cores / safetyFactor)
    val default = math.min(maxPageSize, math.max(minPageSize, size))
    // spark.buffer.pageSize
    conf.get(BUFFER_PAGESIZE).getOrElse(default)
  }
```
# 4.MemoryManger里面的关键方法
## 4.1申请存储内存
```
/**
   * Acquire N bytes of memory to cache the given block, evicting existing ones if necessary.
   * 获取N字节的内存以缓存给定的块，必要时驱逐现有的块
   * @return whether all N bytes were successfully granted.
   */
  def acquireStorageMemory(blockId: BlockId, numBytes: Long, memoryMode: MemoryMode): Boolean
```
## 4.2申请展开内存
```
  /**
   * Acquire N bytes of memory to unroll the given block, evicting existing ones if necessary.
   * 获取N字节的内存以展开给定的块，必要时驱逐现有的块
   *
   * @return whether all N bytes were successfully granted.
   */
  def acquireUnrollMemory(blockId: BlockId, numBytes: Long, memoryMode: MemoryMode): Boolean
```
## 4.3申请执行内存
```
/**
   * Try to acquire up to `numBytes` of execution memory for the current task and return the
   * number of bytes obtained, or 0 if none can be allocated.
   * 尝试为当前任务获取最多“ numBytes”个执行内存，并返回获得的字节数；如果不能分配任何字节，则返回0
   * This call may block until there is enough free memory in some situations, to make sure each
   * task has a chance to ramp up to at least 1 / 2N of the total memory pool (where N is the # of
   * active tasks) before it is forced to spill. This can happen if the number of tasks increase
   * but an older task had a lot of memory already.
   * 在某些情况下，此调用可能会阻塞，直到有足够的可用内存为止，以确保在强制执行溢出之前，每个任务都有机会增加到总内存池的至
   * 少1/2N（其中N是活动任务的内存）。 。如果任务数量增加但较旧的任务已经有很多内存，则可能会发生这种情况
   */
  private[memory]
  def acquireExecutionMemory(
      numBytes: Long,
      taskAttemptId: Long,
      memoryMode: MemoryMode): Long
```
## 4.4释放给定任务的numBytes大小内存
```
 /**
   * Release numBytes of execution memory belonging to the given task.
   * 释放属于给定任务的numBytes执行内存。
   */
  private[memory]
  def releaseExecutionMemory(
      numBytes: Long,
      taskAttemptId: Long,
      memoryMode: MemoryMode): Unit = synchronized {
    memoryMode match {
      case MemoryMode.ON_HEAP => onHeapExecutionMemoryPool.releaseMemory(numBytes, taskAttemptId)
      case MemoryMode.OFF_HEAP => offHeapExecutionMemoryPool.releaseMemory(numBytes, taskAttemptId)
    }
  }
```
## 4.5释放给定任务的全部内存
```
/**
   * Release all memory for the given task and mark it as inactive (e.g. when a task ends).
   * 释放给定任务的所有内存，并将其标记为非活动状态（例如，任务结束时）
   * @return the number of bytes freed.
   */
  private[memory] def releaseAllExecutionMemoryForTask(taskAttemptId: Long): Long = synchronized {
    onHeapExecutionMemoryPool.releaseAllMemoryForTask(taskAttemptId) +
      offHeapExecutionMemoryPool.releaseAllMemoryForTask(taskAttemptId)
  }
```
还有很多其他的方法，这里不再一一展开