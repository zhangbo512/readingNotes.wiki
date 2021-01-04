# Task
## 类的定义
```
/**
 * A unit of execution. We have two kinds of Task's in Spark:
 *
 *  - [[org.apache.spark.scheduler.ShuffleMapTask]]
 *  - [[org.apache.spark.scheduler.ResultTask]]
 *
 * A Spark job consists of one or more stages. The very last stage in a job consists of multiple
 * ResultTasks, while earlier stages consist of ShuffleMapTasks. A ResultTask executes the task
 * and sends the task output back to the driver application. A ShuffleMapTask executes the task
 * and divides the task output to multiple buckets (based on the task's partitioner).
 *
 * @param stageId id of the stage this task belongs to
 * @param stageAttemptId attempt id of the stage this task belongs to
 * @param partitionId index of the number in the RDD
 * @param localProperties copy of thread-local properties set by the user on the driver side.
 * @param serializedTaskMetrics a `TaskMetrics` that is created and serialized on the driver side
 *                              and sent to executor side.
 *
 * The parameters below are optional:
 * @param jobId id of the job this task belongs to
 * @param appId id of the app this task belongs to
 * @param appAttemptId attempt id of the app this task belongs to
 * @param isBarrier whether this task belongs to a barrier stage. Spark must launch all the tasks
 *                  at the same time for a barrier stage.
 */
private[spark] abstract class Task[T](
    val stageId: Int,
    val stageAttemptId: Int,
    val partitionId: Int,
    @transient var localProperties: Properties = new Properties,
    // The default value is only used in tests.
    serializedTaskMetrics: Array[Byte] =
      SparkEnv.get.closureSerializer.newInstance().serialize(TaskMetrics.registered).array(),
    val jobId: Option[Int] = None,
    val appId: Option[String] = None,
    val appAttemptId: Option[String] = None,
    val isBarrier: Boolean = false) extends Serializable
```
需要注意这段注解：
`A Spark job consists of one or more stages. The very last stage in a job consists of multiple ResultTasks, while earlier stages consist of ShuffleMapTasks. A ResultTask executes the task and sends the task output back to the driver application. A ShuffleMapTask executes the task and divides the task output to multiple buckets (based on the task's partitioner).`
这里需要搞清楚几个概念：
* job
* stages
* last stage -> ResultTasks -> driver application
* earlier stages -> ShuffleMapTasks -> output to multiple buckets (based on the task's partitioner)

## Run方法
```
/**
   * Called by [[org.apache.spark.executor.Executor]] to run this task.
   *
   * @param taskAttemptId an identifier for this task attempt that is unique within a SparkContext.
   * @param attemptNumber how many times this task has been attempted (0 for the first attempt)
   * @param resources other host resources (like gpus) that this task attempt can access
   * @return the result of the task along with updates of Accumulators.
   */
  final def run(
      taskAttemptId: Long,
      attemptNumber: Int,
      metricsSystem: MetricsSystem,
      resources: Map[String, ResourceInformation]): T = {
    SparkEnv.get.blockManager.registerTask(taskAttemptId)
    // TODO SPARK-24874 Allow create BarrierTaskContext based on partitions, instead of whether
    // the stage is barrier.
    /** 1、初始化一个 TaskContextImpl  */
    val taskContext = new TaskContextImpl(
      stageId,
      stageAttemptId, // stageAttemptId and stageAttemptNumber are semantically equal
      partitionId,
      taskAttemptId,
      attemptNumber,
      taskMemoryManager,
      localProperties,
      metricsSystem,
      metrics,
      resources)

    context = if (isBarrier) {
      new BarrierTaskContext(taskContext)
    } else {
      taskContext
    }
    /** 2、初始化 InputFileBlock */
    InputFileBlockHolder.initialize()
    /** 3、给Task上下文设置值  */
    TaskContext.setTaskContext(context)
    taskThread = Thread.currentThread()

    if (_reasonIfKilled != null) {
      kill(interruptThread = false, _reasonIfKilled)
    }

    new CallerContext(
      "TASK",
      SparkEnv.get.conf.get(APP_CALLER_CONTEXT),
      appId,
      appAttemptId,
      jobId,
      Option(stageId),
      Option(stageAttemptId),
      Option(taskAttemptId),
      Option(attemptNumber)).setCurrentContext()
    try {
      /** 4、调用子类的runTask方法 */
      runTask(context)
    } 
  }
```
注：为了简介我们删除了spark对于执行task失败的一些处理细节，这里只关心核心细节
通过上面的注释，我们可以知道在这抽象的Task的run方法里面主要住了一些初始化的工作，核心的执行逻辑调用了子类的 runTask().
通过上面代码，我们需要关注一下几点：
* Task的run方法是被 spark的Executor调用的
* 我们要学会设计和使用Context的相关概念，在做全局追踪和变量使用的时候非常有用
* 要用链路追踪的思想，同时需要明白在java里面很多逻辑都是由一个线程完成的，所以线程是实现调用链追踪的一个入口。<br>

***

上面说到，runTask是由Task的子类实现的，那么我们这里不妨看一下Task都有哪些子类呢？ <br>
通过源码我们发现Task总共由七个实现类。这里我们暂时只关注其中两个：ResultTask、ShuffleMapTask <br>
按照之前的介绍，我们根据stage的顺序，先来看ShuffleMapTask的实现细节,在了解其实现细节之前我们还是先来熟悉下这个类
### ShuffleMapTask
老规矩，第一步看他的类定义和类注解
```
/**
 * A ShuffleMapTask divides the elements of an RDD into multiple buckets (based on a partitioner
 * specified in the ShuffleDependency).
 *
 * See [[org.apache.spark.scheduler.Task]] for more information.
 *
 * @param stageId id of the stage this task belongs to
 * @param stageAttemptId attempt id of the stage this task belongs to
 * @param taskBinary broadcast version of the RDD and the ShuffleDependency. Once deserialized,
 *                   the type should be (RDD[_], ShuffleDependency[_, _, _]).
 * @param partition partition of the RDD this task is associated with
 * @param locs preferred task execution locations for locality scheduling
 * @param localProperties copy of thread-local properties set by the user on the driver side.
 * @param serializedTaskMetrics a `TaskMetrics` that is created and serialized on the driver side
 *                              and sent to executor side.
 *
 * The parameters below are optional:
 * @param jobId id of the job this task belongs to
 * @param appId id of the app this task belongs to
 * @param appAttemptId attempt id of the app this task belongs to
 * @param isBarrier whether this task belongs to a barrier stage. Spark must launch all the tasks
 *                  at the same time for a barrier stage.
 */
private[spark] class ShuffleMapTask(
    stageId: Int,
    stageAttemptId: Int,
    taskBinary: Broadcast[Array[Byte]],
    partition: Partition,
    @transient private var locs: Seq[TaskLocation],
    localProperties: Properties,
    serializedTaskMetrics: Array[Byte],
    jobId: Option[Int] = None,
    appId: Option[String] = None,
    appAttemptId: Option[String] = None,
    isBarrier: Boolean = false)
  extends Task[MapStatus](stageId, stageAttemptId, partition.index, localProperties,
    serializedTaskMetrics, jobId, appId, appAttemptId, isBarrier)
  with Logging 
```
通过上面的注解我们这个类的核心职责是：`A ShuffleMapTask divides the elements of an RDD into multiple buckets (based on a partitioner specified in the ShuffleDependency)` <br>
接下来具体看runTask()方法：
```
override def runTask(context: TaskContext): MapStatus = {
    // Deserialize the RDD using the broadcast variable.
    val threadMXBean = ManagementFactory.getThreadMXBean
    val deserializeStartTimeNs = System.nanoTime()
    val deserializeStartCpuTime = if (threadMXBean.isCurrentThreadCpuTimeSupported) {
      threadMXBean.getCurrentThreadCpuTime
    } else 0L
    /**1、获取序列化器 */
    val ser = SparkEnv.get.closureSerializer.newInstance()
    /**2、反序列化通过广播发送过来的the RDD and the ShuffleDependency  */
    val rddAndDep = ser.deserialize[(RDD[_], ShuffleDependency[_, _, _])](
      ByteBuffer.wrap(taskBinary.value), Thread.currentThread.getContextClassLoader)
    _executorDeserializeTimeNs = System.nanoTime() - deserializeStartTimeNs
    _executorDeserializeCpuTime = if (threadMXBean.isCurrentThreadCpuTimeSupported) {
      threadMXBean.getCurrentThreadCpuTime - deserializeStartCpuTime
    } else 0L
    /** 3、获取Rdd和他的dep */
    val rdd = rddAndDep._1
    val dep = rddAndDep._2
    // While we use the old shuffle fetch protocol[协议], we use partitionId as mapId in the
    // ShuffleBlockId construction.
    /** 4、如果使用老的协议的时候mapId=partitionId 否则使用 taskAttemptId */
    val mapId = if (SparkEnv.get.conf.get(config.SHUFFLE_USE_OLD_FETCH_PROTOCOL)) {
      partitionId
    } else context.taskAttemptId()
    /** 5、调用ShuffleWriteProcessor的write方法 */
    dep.shuffleWriterProcessor.write(rdd, dep, mapId, context, partition)
  }
```
该方法核心做了以下几件事：<br>
* 获取序列化器
* 调用序列化器的反序列方法将通过广播发送过来的RDD和ShuffleDependency字节码文件
* 拆解得到RDD和其Dep
* 根据协议版本初始化mapId
* 调用ShuffleWriteProcessor的write方法

### ShuffleWriteProcessor
```
**
 * The interface for customizing shuffle write process. The driver create a ShuffleWriteProcessor
 * and put it into [[ShuffleDependency]], and executors use it in each ShuffleMapTask.
 */
private[spark] class ShuffleWriteProcessor 
```
注：executors use it in each ShuffleMapTask <br>
然后看看ShuffleWriteProcessor的Writer方法
```
/**
   * The write process for particular partition, it controls the life circle of [[ShuffleWriter]]
   * get from [[ShuffleManager]] and triggers rdd compute, finally return the [[MapStatus]] for
   * this task.
   */
  def write(
      rdd: RDD[_],
      dep: ShuffleDependency[_, _, _],
      mapId: Long,
      context: TaskContext,
      partition: Partition): MapStatus = {
    var writer: ShuffleWriter[Any, Any] = null
    try {
      /** 1、获取ShuffleManager  */
      val manager = SparkEnv.get.shuffleManager
      /** 2、获取ShuffleWriter */
      writer = manager.getWriter[Any, Any](
        dep.shuffleHandle,
        mapId,
        context,
        createMetricsReporter(context))
      /** 3、调用ShuffleWriter的write方法 */
      writer.write(
        rdd.iterator(partition, context).asInstanceOf[Iterator[_ <: Product2[Any, Any]]])
      writer.stop(success = true).get
    } catch {
  }
```
在这个方法中又引入了一个重要的类：SortShuffleManager。就是通过它获取Map端的writer和Reduce端reader<br>
在获取SortShuffleManage后紧接着调用了一个getWriter的方法，获取一个Map端的Writer[ShuffleWriter]，作用便是将Rdd写入内存或者溢出到磁盘上面。ShuffleWriter依然是一个抽象类，有一个核心方法 write,方法定义如下：`def write(records: Iterator[Product2[K, V]]): Unit`。具体实现由子类完成，总共有三个实现类，分别如下：
* BypassMergeSortShuffleWriter
* SortShuffleWriter
* UnsafeShuffleWriter
在具体讨论ShuffleWriter之前我们先来看看SortShuffleManage这个类，就先从 registerShuffle 这个方法说起，这个方法将会决定着Task的Map端到底该使用哪一个ShufflwWriter的实现类，接下来就来具体看看他的代码：
```
  /**
   * Obtains a [[ShuffleHandle]] to pass to tasks.
   */
  override def registerShuffle[K, V, C](
      shuffleId: Int,
      dependency: ShuffleDependency[K, V, C]): ShuffleHandle = {
    if (SortShuffleWriter.shouldBypassMergeSort(conf, dependency)) {
      // If there are fewer than spark.shuffle.sort.bypassMergeThreshold partitions and we don't
      // need map-side aggregation, then write numPartitions files directly and just concatenate
      // them at the end. This avoids doing serialization and deserialization twice to merge
      // together the spilled files, which would happen with the normal code path. The downside is
      // having multiple files open at a time and thus more memory allocated to buffers.
      /** 如果分区数量少于spark.shuffle.sort.bypassMergeThreshold并且我们不需要MAP端聚合，则直接编写numPartitions文件，
       * 最后将它们连接起来。 这样可以避免执行两次序列化和反序列化以将溢出的文件合并在一起，而正常的代码路径会发生这种情况。
       * 缺点是一次打开多个文件，因此分配给缓冲区的内存更多
       */
      /** 1、 */
      new BypassMergeSortShuffleHandle[K, V](
        shuffleId, dependency.asInstanceOf[ShuffleDependency[K, V, V]])
    } else if (SortShuffleManager.canUseSerializedShuffle(dependency)) {
      /** 2、 */
      // Otherwise, try to buffer map outputs in a serialized form, since this is more efficient:
      new SerializedShuffleHandle[K, V](
        shuffleId, dependency.asInstanceOf[ShuffleDependency[K, V, V]])
    } else {
      /** 3、 */
      // Otherwise, buffer map outputs in a deserialized form:
      new BaseShuffleHandle(shuffleId, dependency)
    }
  }
```
该方法根据不同的条件会返回不同的ShuffleHandle，这个返回结果将会在后面决定着使用什么样的ShuffleWriter.下面就来对这三种情况做说明，犹如注释所示，我们称其位条件1 2 3.
* 条件1【BypassMergeSortShuffleHandle】：如果依赖的RDD不存在map端的combine,并且依赖的RDD的分区数量小于等于spark.shuffle.sort.bypassMergeThreshold 的属性值(默认为200)，则返回BypassMergeSortShuffleHandle
* 条件2【SerializedShuffleHandle】：依赖RDD支持重定位的序列化、map端不需要聚合、分区数小于16777216则返回SerializedShuffleHandle。
* 条件3【BaseShuffleHandle】：条件1和条件2都不满足的情况下返回 BaseShuffleHandle

## 获取ShuffleWriter的逻辑
```
 /** Get a writer for a given partition. Called on executors by map tasks. */
  override def getWriter[K, V](
      /** 依赖于上面的registerShuffle */
      handle: ShuffleHandle,
      mapId: Long,
      context: TaskContext,
      metrics: ShuffleWriteMetricsReporter): ShuffleWriter[K, V] = {
    val mapTaskIds = taskIdMapsForShuffle.computeIfAbsent(
      handle.shuffleId, _ => new OpenHashSet[Long](16))
    mapTaskIds.synchronized { mapTaskIds.add(context.taskAttemptId()) }
    val env = SparkEnv.get
    /** shuffleHandle 在这里做模式匹配 */
    handle match {
      case unsafeShuffleHandle: SerializedShuffleHandle[K @unchecked, V @unchecked] =>
        new UnsafeShuffleWriter(
          env.blockManager,
          context.taskMemoryManager(),
          unsafeShuffleHandle,
          mapId,
          context,
          env.conf,
          metrics,
          shuffleExecutorComponents)
      case bypassMergeSortHandle: BypassMergeSortShuffleHandle[K @unchecked, V @unchecked] =>
        new BypassMergeSortShuffleWriter(
          env.blockManager,
          bypassMergeSortHandle,
          mapId,
          env.conf,
          metrics,
          shuffleExecutorComponents)
      case other: BaseShuffleHandle[K @unchecked, V @unchecked, _] =>
        new SortShuffleWriter(
          shuffleBlockResolver, other, mapId, context, shuffleExecutorComponents)
    }
  }
```
上面的代码主题逻辑是根据模式匹配获取Writer:</br>
* UnsafeShuffleWriter
* BypassMergeSortShuffleWriter
* SortShuffleWriter
以上三个Writer会专门处理不同的逻辑，后面会专门讲解







