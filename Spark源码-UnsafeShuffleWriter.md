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
