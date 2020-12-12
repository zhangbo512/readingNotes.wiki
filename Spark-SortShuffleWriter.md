# 类定义
```
private[spark] class SortShuffleWriter[K, V, C](
    shuffleBlockResolver: IndexShuffleBlockResolver,
    handle: BaseShuffleHandle[K, V, C],
    mapId: Long,
    context: TaskContext,
    shuffleExecutorComponents: ShuffleExecutorComponents)
  extends ShuffleWriter[K, V] 
```
通过[Spark-Task](https://github.com/zhangbo512/readingNotes/wiki/Spark-Task)我们应该对上面几个参数并不会显得太陌生了。<br>
然后我们来看看他的write方法:
```
/** Write a bunch of records to this task's output */
  override def write(records: Iterator[Product2[K, V]]): Unit = {

    /** 1、创建ExternalSorter，如果需要做map端的聚合，则需要传入 排序器和aggregator聚合算子  */
    sorter = if (dep.mapSideCombine) {
      new ExternalSorter[K, V, C](
        context, dep.aggregator, Some(dep.partitioner), dep.keyOrdering, dep.serializer)
    } else {
      // In this case we pass neither an aggregator nor an ordering to the sorter, because we don't
      // care whether the keys get sorted in each partition; that will be done on the reduce side
      // if the operation being run is sortByKey.
      // 在map端没有聚合操作 我们不需要关注是否需要根据key在分区中排序
      new ExternalSorter[K, V, V](
        context, aggregator = None, Some(dep.partitioner), ordering = None, dep.serializer)
    }
    /** 2、落入缓存  PartitionedAppendOnlyMap[K, C] new PartitionedPairBuffer[K, C]*/
    sorter.insertAll(records)
    // Don't bother including the time to open the merged output file in the shuffle write time,
    // because it just opens a single file, so is typically too fast to measure accurately
    // (see SPARK-3570).
    /** 3、创建一个map端写入器，负责持久化该map任务的所有分区字节 */
    val mapOutputWriter = shuffleExecutorComponents.createMapOutputWriter(
      dep.shuffleId, mapId, dep.partitioner.numPartitions)
    /** 4、持久化缓存中的分区字节 */
    sorter.writePartitionedMapOutput(dep.shuffleId, mapId, mapOutputWriter)
    /** 5、提交并记录文件长度 */
    val partitionLengths = mapOutputWriter.commitAllPartitions()
    /** 6、更新map状态器 */
    mapStatus = MapStatus(blockManager.shuffleServerId, partitionLengths, mapId)
  }
```
上面总共分了六个步骤来完成：<br>
* 创建ExternalSorter，如果需要做map端的聚合，则需要传入 排序器和aggregator聚合算子
* 调用ExternalSorter的insert函数，将数据落入缓存  PartitionedAppendOnlyMap[K, C] new PartitionedPairBuffer[K, C]
* 创建一个map端写入器，负责持久化该map任务的所有分区字节
* 持久化缓存中的分区字节
* 提交并记录文件长度
* 更新map状态器 
接下来我们将对这些步骤一点点的解读和分析


