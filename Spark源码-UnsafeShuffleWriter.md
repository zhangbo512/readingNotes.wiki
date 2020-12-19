# 类定义
```
class UnsafeShuffleWriter<K, V> extends ShuffleWriter<K, V>
```
同样继承于 ShuffleWriter,所以可以猜测肯定也会有对Write的实现
```
 @Override
    public void write(scala.collection.Iterator<Product2<K, V>> records) throws IOException {
        // Keep track of success so we know if we encountered an exception
        // We do this rather than a standard try/catch/re-throw to handle
        // generic throwables.
        boolean success = false;
        try {
            // 1、迭代对象集合
            while (records.hasNext()) {
                insertRecordIntoSorter(records.next());
            }
            closeAndWriteOutput();
            success = true;
        } finally {
            // 这里为了简洁性忽略掉
        }
    }
```
可以发现同样是通过迭代器操作records集合，其中又调用了insertRecordIntoSorter(records.next())方法，并且最后调了closeAndWriteOutput()，下面我们就来看看这两个方法。
# Write
```
/**
     * 真正的写入逻辑
     *
     * @param record 待写入的记录
     * @throws IOException
     */
    @VisibleForTesting
    void insertRecordIntoSorter(Product2<K, V> record) throws IOException {
        assert (sorter != null);
        // 1、获取key
        final K key = record._1();
        // 2、根据key获取分区Id
        final int partitionId = partitioner.getPartition(key);
        // 3、serBuffer lei MyByteArrayOutputStream extends ByteArrayOutputStream,将 count = 0
        serBuffer.reset();
        // 4、调用序列化器的  writeKey[T: ClassTag](key: T): SerializationStream = writeObject(key)，这里涉及到一个scala的语言特性
        serOutputStream.writeKey(key, OBJECT_CLASS_TAG);
        // 5、writeValue[T: ClassTag](value: T): SerializationStream = writeObject(value) 如上4，其实最终都调用了序列化器的 writeObject方法
        // 序列化器的实现两种： a、java本身自带的 b、kryo类型的。如果是使用的Java自带的最终会调用ObjectOutputStream
        serOutputStream.writeValue(record._2(), OBJECT_CLASS_TAG);
        // 6、根据序列化器的不同，实现不同。大概意思是将 数据刷入 serBuffer 中去
        serOutputStream.flush();
        final int serializedRecordSize = serBuffer.size();
        assert (serializedRecordSize > 0);
        // 7、在解析这行代码前我们需要搞清楚 serBuffer这个容器里面的值是如何填充进去的 
        // 在 open()函数里面可以找到如下代码： 
        // serBuffer = new MyByteArrayOutputStream(DEFAULT_INITIAL_SER_BUFFER_SIZE);
        // serOutputStream = serializer.serializeStream(serBuffer);
        // 这样 serOutputStream 就和 serBuffer关联了
        // 然后会调用 ShuffleExternalSorter的 insertRecord
        sorter.insertRecord(
                serBuffer.getBuf(), Platform.BYTE_ARRAY_OFFSET, serializedRecordSize, partitionId);
    }

```
上面的主要分了七个步骤来实现数据的写入，但是其实最核心的逻辑恰恰在第7步，即调用ShuffleExternalSorter的insertRecord方法，稍后我们会对比着ExternalSorter一起分析，他们在功能上类似。

# closeAndWriteOutput
下面我们就来看看 closeAndWriteOutput方法所做的事情
```
 @VisibleForTesting
    void closeAndWriteOutput() throws IOException {
        assert (sorter != null);
        // 1、 更新内存的使用计数
        updatePeakMemoryUsed();
        // 2、一些变量置空
        serBuffer = null;
        serOutputStream = null;
        // 3、调用spill方法，即将内存数据溢出到磁盘
        final SpillInfo[] spills = sorter.closeAndGetSpills();
        sorter = null;
        final long[] partitionLengths;
        try {
            // 4、合并小文件
            partitionLengths = mergeSpills(spills);
        } finally {
            for (SpillInfo spill : spills) {
                if (spill.file.exists() && !spill.file.delete()) {
                    logger.error("Error while deleting spill file {}", spill.file.getPath());
                }
            }
        }
        mapStatus = MapStatus$.MODULE$.apply(
                blockManager.shuffleServerId(), partitionLengths, mapId);
    }
```
通过注释我们知道，主要是做了如下几件事：
* 将内存的数据溢出到磁盘
* 合并小文件
但是具体溢出逻辑将会在分析ShuffleExternalSorter类时详细分析，接下来我们看看是如何合并小文件的。

# mergeSpills方法：
```
/**
     * 合并溢出小文件
     * Merge zero or more spill files together, choosing the fastest merging strategy based on the
     * number of spills and the IO compression codec.
     *
     * @return the partition lengths in the merged file.
     */
    private long[] mergeSpills(SpillInfo[] spills) throws IOException {
        long[] partitionLengths;
        // 当内存溢出得到的文件个数为0的时候
        if (spills.length == 0) {
            final ShuffleMapOutputWriter mapWriter = shuffleExecutorComponents
                    .createMapOutputWriter(shuffleId, mapId, partitioner.numPartitions());
            return mapWriter.commitAllPartitions();
        } else if (spills.length == 1) {
            // 当内存溢出得到的文件个数为1的时候(作为分析的例子)
            Optional<SingleSpillShuffleMapOutputWriter> maybeSingleFileWriter =
                    shuffleExecutorComponents.createSingleFileMapOutputWriter(shuffleId, mapId);
            if (maybeSingleFileWriter.isPresent()) {
                // Here, we don't need to perform any metrics updates because the bytes written to this
                // output file would have already been counted as shuffle bytes written.
                partitionLengths = spills[0].partitionLengths;
                // 真正执行该方法的实现类：LocalDiskSingleSpillMapOutputWriter
                maybeSingleFileWriter.get().transferMapSpillFile(spills[0].file, partitionLengths);
            } else {
                partitionLengths = mergeSpillsUsingStandardWriter(spills);
            }
        } else {
            // 当内存溢出得到的文件个数为大于1的时候
            partitionLengths = mergeSpillsUsingStandardWriter(spills);
        }
        return partitionLengths;
    }
```
从上面的方法我们可以看出来针对内存溢出形成的文件数量的不同会有不同的处理逻辑，我们这里简单分析下针对溢出得到文件数量为1的情况。在开始具体分析之前我们先来回顾一下SpillInfo这个一处文件描述类的类结构信息：
```
/**
 * Metadata for a block of data written by {@link ShuffleExternalSorter}.
 */
final class SpillInfo {
  final long[] partitionLengths;
  final File file;
  final TempShuffleBlockId blockId;

  SpillInfo(int numPartitions, File file, TempShuffleBlockId blockId) {
    this.partitionLengths = new long[numPartitions];
    this.file = file;
    this.blockId = blockId;
  }
}
```
这里简单的展示方便后面的进一步分析。以下代码是针对溢出文件只有一个时的代码处理逻辑：
```
// 当内存溢出得到的文件个数为1的时候(作为分析的例子)
            Optional<SingleSpillShuffleMapOutputWriter> maybeSingleFileWriter =
                    shuffleExecutorComponents.createSingleFileMapOutputWriter(shuffleId, mapId);
            if (maybeSingleFileWriter.isPresent()) {
                // Here, we don't need to perform any metrics updates because the bytes written to this
                // output file would have already been counted as shuffle bytes written.
                partitionLengths = spills[0].partitionLengths;
                // 真正执行该方法的实现类：LocalDiskSingleSpillMapOutputWriter
                maybeSingleFileWriter.get().transferMapSpillFile(spills[0].file, partitionLengths);
```
1、创建SingleSpillShuffleMapOutputWriter，通过源码我们发现这只是一个接口，唯一的实现类：LocalDiskSingleSpillMapOutputWriter，并且实现了方法transferMapSpillFile(
      File mapSpillFile,
      long[] partitionLengths)

2、通过SpillInfo 获取分区数量
3、调用LocalDiskSingleSpillMapOutputWriter的transferMapSpillFile方法。<br>

下面来看下transferMapSpillFile的实现：
```
 @Override
  public void transferMapSpillFile(
      File mapSpillFile,
      long[] partitionLengths) throws IOException {
    // The map spill file already has the proper format, and it contains all of the partition data.
    // So just transfer it directly to the destination without any merging.
    File outputFile = blockResolver.getDataFile(shuffleId, mapId);
    File tempFile = Utils.tempFileWith(outputFile);
    // Move or rename a file to a target file[NIO]
    Files.move(mapSpillFile.toPath(), tempFile.toPath());
    blockResolver.writeIndexFileAndCommit(shuffleId, mapId, partitionLengths, tempFile);
  }
```
上面主要有做了三件事：<br>
* blockResolver.getDataFile(shuffleId, mapId)：根据注释 map端溢出文件已经具有正确的格式，并且包含所有分区数据，因此，无需任何合并即可直接将其转移到目的地
* Files.move(mapSpillFile.toPath(), tempFile.toPath());NIO的一个文件操作方法，将文件移动或重命名为目标文件
* 调用blockResolver.writeIndexFileAndCommit(shuffleId, mapId, partitionLengths, tempFile);[这个类暂时不展开]感兴趣的可以去源码org.apache.spark.shuffle.IndexShuffleBlockResolver#writeIndexFileAndCommit找到该方法的解释和具体实现细节


看了上面只有一个SpillFile时的merge似乎过于简单，下面我们来看看更复杂的,这里省略一些细节，根据源码里面的注释我们发现org.apache.spark.shuffle.sort.UnsafeShuffleWriter#mergeSpillsWithTransferTo实现的多文件合并是最优质的，下面我们就来看看该方法的实现：
```
 /**
     * Merges spill files by using NIO's transferTo to concatenate spill partitions' bytes.
     * This is only safe when the IO compression codec and serializer support concatenation of
     * serialized streams.
     *
     * @param spills    the spills to merge.
     * @param mapWriter the map output writer to use for output.
     * @return the partition lengths in the merged file.
     */
    private void mergeSpillsWithTransferTo(
            SpillInfo[] spills,
            ShuffleMapOutputWriter mapWriter) throws IOException {
        final int numPartitions = partitioner.numPartitions();
        // 1、创建文件通道，java的NIO
        final FileChannel[] spillInputChannels = new FileChannel[spills.length];
        final long[] spillInputChannelPositions = new long[spills.length];

        boolean threwException = true;
        try {
            for (int i = 0; i < spills.length; i++) {
                //2、初始化文件通道
                spillInputChannels[i] = new FileInputStream(spills[i].file).getChannel();
            }
            // 这里的双层循环非常重要 每个ShuffleMapTask依赖与多个partion，而每个partion又会产生多个SpillFiles
            for (int partition = 0; partition < numPartitions; partition++) {
                boolean copyThrewException = true;
                //3、初始化shufflePartitionWriter
                ShufflePartitionWriter writer = mapWriter.getPartitionWriter(partition);
                WritableByteChannelWrapper resolvedChannel = writer.openChannelWrapper()
                        .orElseGet(() -> new StreamFallbackChannelWrapper(openStreamUnchecked(writer)));
                try {
                    // 4、处理依赖分区 partition 所产生的SpillFile
                    for (int i = 0; i < spills.length; i++) {
                        long partitionLengthInSpill = spills[i].partitionLengths[partition];
                        final FileChannel spillInputChannel = spillInputChannels[i];
                        final long writeStartTime = System.nanoTime();
                        // 5、实现文件拷贝 java.nio.channels.FileChannel.transferTo
                        Utils.copyFileStreamNIO(
                                spillInputChannel,
                                resolvedChannel.channel(),
                                spillInputChannelPositions[i],
                                partitionLengthInSpill);
                        copyThrewException = false;
                        spillInputChannelPositions[i] += partitionLengthInSpill;
                        writeMetrics.incWriteTime(System.nanoTime() - writeStartTime);
                    }
                } finally {
                    Closeables.close(resolvedChannel, copyThrewException);
                }
                // 6、监控数据回写
                long numBytes = writer.getNumBytesWritten();
                writeMetrics.incBytesWritten(numBytes);
            }
            threwException = false;
        } finally {
            // To avoid masking exceptions that caused us to prematurely enter the finally block, only
            // throw exceptions during cleanup if threwException == false.
            for (int i = 0; i < spills.length; i++) {
                assert (spillInputChannelPositions[i] == spills[i].file.length());
                // 7、关闭文件流
                Closeables.close(spillInputChannels[i], threwException);
            }
        }
    }
```
上面代码是针对内存spill产生多个文件时的合并逻辑，正如注释所示需要关注的是那个双层for循环。每一个ShuffleMapTask可能会依赖多个Partition。所以这里的第一个层循环时遍历以来的Partition,第二层循环时遍历的每个Partition所产生的SpillFiles。







