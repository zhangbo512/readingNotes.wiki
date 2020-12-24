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

