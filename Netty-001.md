# 认识Java NIO
## 传统的IO模型
* 套接字的事件类型：accept[连接]、read[读事件]、write[写事件]
* 传统线程模型：一个线程处理一个完整的套接字流程，在以上三个事件类型中都存在阻塞的可能的
## 新的IO模型-NIO
* 套接字事件类型：新的连接、读就绪、写就绪
* NIO中的三个核心对象 Channel、Selector、Socket
* NIO伪代码
```
while(Channel channel = Selector.select) {
     Event event = channel.event;
     switch(event) {
       case read: {}
       case write: {}
       case accept:{}
     }
}
```
根据上面的的伪代码我们可以拆分出一种思想：即启动一个线程专门轮询事件，然后使用线程池分别处理事件.

# NioEventLoopGroup 初始化流程
* 加载 MultithreadEventLoopGroup 
* 静态代买快初始化 DEFAULT_EVENT_LOOP_THREADS=24
* 一顿构造方法的调用之后来到 MultithreadEventExecutorGroup
* 初始化executor = new ThreadPerTaskExecutor(newDefaultThreadFactory());
```
// 获取 ThreadFactory
protected ThreadFactory newDefaultThreadFactory() {
        return new DefaultThreadFactory(getClass());
    }
```
* ThreadPerTaskExecutor类的简介
```
public final class ThreadPerTaskExecutor implements Executor {
    private final ThreadFactory threadFactory;
    @Override
    public void execute(Runnable command) {
        // 通过线程工厂创建线程消费 command
        threadFactory.newThread(command).start();
    }
}
```
* 线程工厂创建线程的方法
```
// FastThreadLocalThread是netty继承Thread实现的
protected Thread newThread(Runnable r, String name) {
        return new FastThreadLocalThread(threadGroup, r, name);
    }
```
* 初始化EventExecutor[] children
* EventExecutor的继承结构
```
Executor
   \
 ExecutorService
     \
 ScheduledExecutorService|Iterable
               \            \
             EventExecutorGroup
                      \
                 EcentExecutor
                       \
                    EventLoop
                        \
                    SingleThreadEventLoop
                         \
                    NioEventLoop
```
通过上面的继承结构我们需要重点关注NioEventLoop。现在可以初步得出一些结论：<br>
NioEventLoopGroup 的初始化主要做了如下几件事：
1. 创建 ThreadPerTaskExecutor的对象实例 executor，该实例以参数的方式传递到了很多类的构造参数里面，后面会很有用。
2. 每个NioEventLoopGroup 会包含一个NioEventLoop数组，数组长度默认为24
3. 在NioEventLoop的代码中有一段静态代码快是为了解决 NIO bug的
4. 每个NioEventLoop的构造函数中都会初始化Selector



