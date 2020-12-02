# ExternalSorter
## 1、类的继承结构

ExternalSorter	-> Spillable-> MemoryConsumer<br>

## 2、构造方法
```
private[spark] class ExternalSorter[K, V, C](
    context: TaskContext,
    aggregator: Option[Aggregator[K, V, C]] = None,
    partitioner: Option[Partitioner] = None,
    ordering: Option[Ordering[K]] = None,
    serializer: Serializer = SparkEnv.get.serializer)
  extends Spillable[WritablePartitionedPairCollection[K, C]](context.taskMemoryManager())
```

***

Aggregator:聚合逻辑，主要有三个参数：createCombiner: V => C,mergeValue: (C, V) => C【同一个分区类的聚合逻辑】,mergeCombiners: (C, C) => C)【跨分区的聚合逻辑】

Partitioner：分区信息，主要功能是记录总的分区数量和根据key获取到对应的分区数

Ordering[K]：排序器

Serializer：序列化器，一个抽象类，在spark中主要有 JavaSerializer和 KryoSerializer两种实现
## 3、基础类属性

***
* PartitionedAppendOnlyMap[K, C]:内存容器，当有Aggregator的时候
* PartitionedPairBuffer[K, C]:内存容器，当没有Aggregator的时候
* ArrayBuffer[SpilledFile]:溢出到磁盘的文件描述对象结合，用来做merge
分区器：
```
private val keyComparator: Comparator[K] = ordering.getOrElse((a: K, b: K) => {
    val h1 = if (a == null) 0 else a.hashCode()
    val h2 = if (b == null) 0 else b.hashCode()
    if (h1 < h2) -1 else if (h1 == h2) 0 else 1
  })

  private def comparator: Option[Comparator[K]] = {
    if (ordering.isDefined || aggregator.isDefined) {
      Some(keyComparator)
    } else {
      None
    }
  }
```
辅助类:
```
private[this] case class SpilledFile(
    file: File,
    blockId: BlockId,
    serializerBatchSizes: Array[Long],
    elementsPerPartition: Array[Long])
```
## 4、核心方法
### 4.1 insertAll
```
/**  */
  def insertAll(records: Iterator[Product2[K, V]]): Unit = {
    // TODO: stop combining if we find that the reduction factor isn't high
    val shouldCombine = aggregator.isDefined

    if (shouldCombine) {
      // Combine values in-memory first using our AppendOnlyMap
      val mergeValue = aggregator.get.mergeValue
      /** 1、一个键在分区上的首次遇到创建初始值 */
      val createCombiner = aggregator.get.createCombiner
      var kv: Product2[K, V] = null
      /**
       *  2、匿名函数 这里也可以很好的解释了 combineByKey函数的参数 mergeValue 和 createCombiner
       */
      val update = (hadValue: Boolean, oldValue: C) => {
        if (hadValue) mergeValue(oldValue, kv._2) else createCombiner(kv._2)
      }
      while (records.hasNext) {
        // 记录
        addElementsRead()
        kv = records.next()
        println("key："+kv._1+"===="+"value:"+kv._2)
        /** PartitionedAppendOnlyMap[K, C]  这里的 key(partitionID,)*/
        /** 这里的key是由 分区id和key联合组成的  */
        map.changeValue((getPartition(kv._1), kv._1), update)
        //Spill the current in-memory collection to disk if needed
        /** 内存操作 写缓存到disk */
        maybeSpillCollection(usingMap = true)
      }
    } else {
      // Stick values into our buffer
      while (records.hasNext) {
        addElementsRead()
        val kv = records.next()
        buffer.insert(getPartition(kv._1), kv._1, kv._2.asInstanceOf[C])
        maybeSpillCollection(usingMap = false)
      }
    }
  }
```

***
核心步骤：

1、判断是否shouldCombine，然后根据是否需要聚合走两种不同的逻辑。

2、当需要combine的时候，会分为一下几个步骤：

       1.从聚合函数获取createCombiner

       2.创建update函数，这里也可以很好的解释了 combineByKey函数的参数 mergeValue 和 createCombiner

       3.遍历records，记录集合

       4.调用PartitionedAppendOnlyMap的change方法，最终的底层是使用一个数组【Array】结合平方探测算法将key和value相邻存储的

       5.最后调用maybeSpillCollection方法，将内存数据刷到磁盘中去

3、当不需要combine的时候

       1.遍历records

       2.使用PartitionedPairBuffer的insert方法

       3.调用maybeSpillCollection方法

上面两种流程有几个共同点：

不管是调用changeValue还是调用insert，都会传入getPartition(kv._1)即根据key获取到对应的分区信息
在调用的最后都会调用maybeSpillCollection这个方法
通过分析上面的步骤我们知道：主要是将数据插入内存缓存，并对是否需要使用combine分别使用不同的内存容器，最后都要做是否要从内存溢出到磁盘的一个探测。
### 4.2 maybeSpillCollection
```
/**
   * Spill the current in-memory collection to disk if needed.
   *
   * @param usingMap whether we're using a map or buffer as our current in-memory collection
   */
  private def maybeSpillCollection(usingMap: Boolean): Unit = {
    var estimatedSize = 0L
    if (usingMap) {
      /** 估算当前集合所占内存大小 */
      estimatedSize = map.estimateSize()
      /** 2、分别针对map和buffer */
      /** 3、调用maybeSpill方法 */
      if (maybeSpill(map, estimatedSize)) {
        /** 4、溢出到disk 并重新初始化 map */
        map = new PartitionedAppendOnlyMap[K, C]
      }
    } else {
      /** 和上面类似 */
      estimatedSize = buffer.estimateSize()
      if (maybeSpill(buffer, estimatedSize)) {
        buffer = new PartitionedPairBuffer[K, C]
      }
    }

    if (estimatedSize > _peakMemoryUsedBytes) {
      _peakMemoryUsedBytes = estimatedSize
    }
  }
```

***
核心步骤：

1、估算当前内存缓冲器的大小

2、调用Spillable的maybeSpill方法进行内存溢出操作

maybeSpill:
```
/**
   * Spills the current in-memory collection to disk if needed. Attempts to acquire more
   * memory before spilling.【在开始溢出之前尝试申请更多的内存】
   *
   * @param collection collection to spill to disk
   * @param currentMemory estimated size of the collection in bytes
   * @return true if `collection` was spilled to disk; false otherwise
   */
  protected def maybeSpill(collection: C, currentMemory: Long): Boolean = {
    var shouldSpill = false
    /** Number of elements read from input since last spill 5 * 1024 * 1024 */
    /** myMemoryThreshold = 5 * 1024 * 1024 */
    if (elementsRead % 32 == 0 && currentMemory >= myMemoryThreshold) {
      // Claim【要求】 up to double our current memory from the shuffle memory pool
      // 这里会把内存容器的数据*2
      val amountToRequest = 2 * currentMemory - myMemoryThreshold
      /** 申请逻辑内存  granted为执行逻辑内存申请获取到的内存大小，这里涉及到内存管理模块的知识 */
      val granted = acquireMemory(amountToRequest)
      myMemoryThreshold += granted
      // If we were granted too little memory to grow further (either tryToAcquire returned 0,
      // or we already had more memory than myMemoryThreshold), spill the current collection
      shouldSpill = currentMemory >= myMemoryThreshold
    }
    /**  numElementsForceSpillThreshold = Integer.MAX_VALUE */
    shouldSpill = shouldSpill || _elementsRead > numElementsForceSpillThreshold
    // Actually spill
    if (shouldSpill) {
      _spillCount += 1
      logSpillage(currentMemory)
      /** 调用子类的实现 内存写磁盘的逻辑,有两个实现类ExternalSorter就是其中之一  */
      spill(collection)
      _elementsRead = 0
      _memoryBytesSpilled += currentMemory
      releaseMemory()
    }
    shouldSpill
  }
```
3、如果实施了内存溢出操作则重新初始化内粗缓冲器
### 4.3 spill
```
/**
   * Spill our in-memory collection to a sorted file that we can merge later.
   * We add this file into `spilledFiles` to find it later.
   * 将缓冲区溢出到disk的逻辑
   * @param collection whichever collection we're using (map or buffer)
   */
  override protected[this] def spill(collection: WritablePartitionedPairCollection[K, C]): Unit = {
    /** WritablePartitionedIterator  */
    val inMemoryIterator = collection.destructiveSortedWritablePartitionedIterator(comparator)
    /** 从内存写到磁盘 */
    val spillFile = spillMemoryIteratorToDisk(inMemoryIterator)
    /** new ArrayBuffer[SpilledFile] */
    spills += spillFile
  }
```
### 4.4 spillMemoryIteratorToDisk
```
/**
   * Spill contents of in-memory iterator to a temporary file on disk.
   * 内存写磁盘的详细过程
   */
  private[this] def spillMemoryIteratorToDisk(inMemoryIterator: WritablePartitionedIterator)
      : SpilledFile = {
    // Because these files may be read during shuffle, their compression must be controlled by
    // spark.shuffle.compress instead of spark.shuffle.spill.compress, so we need to use
    // createTempShuffleBlock here; see SPARK-3426 for more context.
    /** 1、创建临时的磁盘快 */
    val (blockId, file) = diskBlockManager.createTempShuffleBlock()

    // These variables are reset after each flush
    var objectsWritten: Long = 0
    val spillMetrics: ShuffleWriteMetrics = new ShuffleWriteMetrics
    /** 2、获取磁盘的writer */
    val writer: DiskBlockObjectWriter =
      blockManager.getDiskWriter(blockId, file, serInstance, fileBufferSize, spillMetrics)
    /** 3、初始化两个容器  batchSizes：记录每个批次写到磁盘中的文件大小 elementsPerPartition：每个分区中的文件数量 */
    // List of batch sizes (bytes) in the order they are written to disk
    val batchSizes = new ArrayBuffer[Long]

    // How many elements we have in each partition
    val elementsPerPartition = new Array[Long](numPartitions)

    // Flush the disk writer's contents to disk, and update relevant variables.
    // The writer is committed at the end of this process.
    def flush(): Unit = {
      val segment = writer.commitAndGet()
      batchSizes += segment.length
      _diskBytesSpilled += segment.length
      objectsWritten = 0
    }

    var success = false
    try {
      /** 3、遍历内存数据的迭代器 */
      while (inMemoryIterator.hasNext) {
        val partitionId = inMemoryIterator.nextPartition()
        require(partitionId >= 0 && partitionId < numPartitions,
          s"partition Id: ${partitionId} should be in the range [0, ${numPartitions})")
        /** 4、调用WritablePartitionedIterator 的 writerNext方法，这里实际是调用了磁盘的 writer来写数据到磁盘 最后实际上是调用的 两个序列化器的写对象的方法 */
        inMemoryIterator.writeNext(writer)
        /** 5、更新记录器 */
        elementsPerPartition(partitionId) += 1
        objectsWritten += 1
        /** 6、刷新writer */
        if (objectsWritten == serializerBatchSize) {
          flush()
        }
      }
      if (objectsWritten > 0) {
        flush()
      } else {
        writer.revertPartialWritesAndClose()
      }
      success = true
    } finally {
      if (success) {
        writer.close()
      } else {
        // This code path only happens if an exception was thrown above before we set success;
        // close our stuff and let the exception be thrown further
        writer.revertPartialWritesAndClose()
        if (file.exists()) {
          if (!file.delete()) {
            logWarning(s"Error deleting ${file}")
          }
        }
      }
    }

    SpilledFile(file, blockId, batchSizes.toArray, elementsPerPartition)
  }
```

***
基本流程：

1、内存容器集合的迭代器作为参数传入

2、创建容纳shuffle数据的临时磁盘快

3、获取临时磁盘快的writer

4、初始化两个容器：batchSizes：记录每个批次写到磁盘中的文件大小 elementsPerPartition：每个分区中的文件数量

5、遍历内存容器

6、调用WritablePartitionedIterator 的 writerNext方法，这里实际是调用了磁盘的 writer来写数据到磁盘 最后实际上是调用的 两个序列化器的写对象的方法

7、更新元素记录器。即每个分区对应的元素数量

8、刷新writer

### 4.5 partitionedIterator
```
/**
   /**
   * Return an iterator over all the data written to this object, grouped by partition and
   * aggregated by the requested aggregator. For each partition we then have an iterator over its
   * contents, and these are expected to be accessed in order (you can't "skip ahead" to one
   * partition without reading the previous one). Guaranteed to return a key-value pair for each
   * partition, in order of partition ID.
   *
   * For now, we just merge all the spilled files in once pass, but this can be modified to
   * support hierarchical merging.
   * Exposed for testing.
   */
  def partitionedIterator: Iterator[(Int, Iterator[Product2[K, C]])] = {
    val usingMap = aggregator.isDefined
    /** 1、根据aggregator.isDefined来获取容器类型 */
    val collection: WritablePartitionedPairCollection[K, C] = if (usingMap) map else buffer
    /** 2、判断溢出文件描述对象容器是否为空 */
    if (spills.isEmpty) {
      /** 2.1 如果唯恐 */
      // Special case: if we have only in-memory data, we don't need to merge streams, and perhaps
      // we don't even need to sort by anything other than partition ID
      if (ordering.isEmpty) {
        /** 仅仅根据分区ID排序 */
        // The user hasn't requested sorted keys, so only sort by partition ID, not key
        groupByPartition(destructiveIterator(collection.partitionedDestructiveSortedIterator(None)))
      } else {
        /** 根据分区ID和key排序 */
        // We do need to sort by both partition ID and key
        groupByPartition(destructiveIterator(
          collection.partitionedDestructiveSortedIterator(Some(keyComparator))))
      }
    } else {
      /** 2.2 合并spills文件碎片 */
      // Merge spilled and in-memory data
      merge(spills, destructiveIterator(
        collection.partitionedDestructiveSortedIterator(comparator)))
    }
  }
```

***

基本流程：<br>
1、根据aggregator.isDefined判断容器类型并获取内存容器对项<br>
2、判断spills是否为空<br>
3、如果为空：<br>
4、如果不为空，执行merge操作。<br>



