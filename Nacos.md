```
import java.util.Properties;
import java.util.concurrent.Executor;
import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.PropertyKeyConst;
import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.listener.Listener;
import com.alibaba.nacos.api.exception.NacosException;
 
/**
 * Config service example
 *
 * @author KayTin
 *
 */
public class ConfigExample {
 
    public static void main(String[] args) throws NacosException, InterruptedException {
        String serverAddr = "localhost";
        String dataId = "skyWalking";
        String group = "SKY-WALKING-GROUP";
        Properties properties = new Properties();
        properties.put(PropertyKeyConst.SERVER_ADDR, serverAddr);
        // 获取 配置服务
        ConfigService configService = NacosFactory.createConfigService(properties);
        // 获取 配置信息
        String content = configService.getConfig(dataId, group, 5000);
        System.out.println(content);
        // 对 配置信息添加监听
        configService.addListener(dataId, group, new Listener() {
            @Override
            public void receiveConfigInfo(String configInfo) {
                System.out.println("recieve:" + configInfo);
            }
 
            @Override
            public Executor getExecutor() {
                return null;
            }
        });
    }
}
```
2、ConfigService 
```
public static ConfigService createConfigService(Properties properties) throws NacosException {
        try {
            Class<?> driverImplClass = Class.forName("com.alibaba.nacos.client.config.NacosConfigService");
            Constructor constructor = driverImplClass.getConstructor(Properties.class);
            ConfigService vendorImpl = (ConfigService)constructor.newInstance(properties);
            return vendorImpl;
        } catch (Throwable var4) {
            throw new NacosException(-400, var4.getMessage());
        }
    }
```
* 通过使用 ConfigFactory的静态方法 createConfigService获取对应的配置服务，需要注意的是这里使用了反射获取。

* ConfigService是一个接口有两个实现类，这里只关注NacosConfigService的实现：



* 通过源码可以发现两个两个核心变量 HttpAgent agent; ClientWorker worker。

* 先来看HttpAgent,它同样是一个接口，有两个实现类，这里先只关注 ServerHttpAgent，其提供了一系列方法，例如：httpGet/httpPost/httpDelete/start. 根据方法名我们可以知道http开头的主要提供了基础的http请求操作。start方法的作用主要是用户来获取 nacos ip list.

* 下面我们来看看 start方法的实现：
```
@Override
    public synchronized void start() throws NacosException {
        serverListMgr.start();
    }
```
一个通过sys修饰的方法，内部调用了ServerListManager的start方法。
```
public synchronized void start() throws NacosException {
 
        if (isStarted || isFixed) {
            return;
        }
 
        GetServerListTask getServersTask = new GetServerListTask(addressServerUrl);
        for (int i = 0; i < initServerlistRetryTimes && serverUrls.isEmpty(); ++i) {
            getServersTask.run();
            try {
                this.wait((i + 1) * 100L);
            } catch (Exception e) {
                LOGGER.warn("get serverlist fail,url: {}", addressServerUrl);
            }
        }
 
        if (serverUrls.isEmpty()) {
            LOGGER.error("[init-serverlist] fail to get NACOS-server serverlist! env: {}, url: {}", name,
                addressServerUrl);
            throw new NacosException(NacosException.SERVER_ERROR,
                "fail to get NACOS-server serverlist! env:" + name + ", not connnect url:" + addressServerUrl);
        }
 
        TimerService.scheduleWithFixedDelay(getServersTask, 0L, 30L, TimeUnit.SECONDS);
        isStarted = true;
    }
```
以上代码是ServerListManager的start

* 初始化一个GetServerListTask [一个实现了Runnable的任务类，核心任务是 get serverlist from nameserver]
* 开始一个for循环，initServerlistRetryTimes[值为5]，意味着支持五次的重试。重试的条件是：重试次数小于5并且serverUrls的集合为空
* 启动GetServerListTask 的任务。这里直接使用了run而不是我们平时使用的 new Thread(Ruunable)
* this.wait((i + 1) * 100L); 这里使用wailt 来实现等待，我们知道wait会释放锁，意味着可能会有其他的线程获取锁来调起这个方法。这里这样做的好处可是释放cpu的执行。还需要注意 这个方法涉及到的一个知识点是：sys fun() {   sys childFun(){}  },在childFun执行了 wailt的时候，fun的锁会是释放嘛？通过测试发现是会释放的。测试代码稍后放出：
* 最后会启动一个scheduleWithFixedDelay去定时执行 GetServerListTask的方法以达到伪实时更新的效果 。通过上面代码我们可以知道的是更新时间为30s.
* 总结来说：分为初始化启动和定时轮询以获取nacos ip list。
补充测试代码：
```
/**
 * <p>
 * desc:wait测试
 * </p>
 *
 * @author KayTin
 * @date:2020/12/2
 */
public class WaitTest {
 
    private static SERVERLISTMGR serverlistmgr;
 
 
    public synchronized void start() throws NacosException, InterruptedException {
        serverlistmgr.start();
    }
 
 
    public static void main(String[] args) throws InterruptedException {
        serverlistmgr = new SERVERLISTMGR();
        for (int i = 0; i < 10; i++) {
            new Thread(() -> {
                try {
                    new WaitTest().start();
                } catch (InterruptedException | NacosException e) {
                    e.printStackTrace();
                }
            }).start();
        }
        Thread.sleep(1000*30);
    }
 
}
 
class SERVERLISTMGR {
    public synchronized void start() throws InterruptedException {
        String var = Thread.currentThread().getId()+":"+Thread.currentThread().getName();
        System.out.println(var);
        this.wait(1000);
        System.out.println(var +"finished wait!");
    }
}
```
以上差不多为本次探究的ServerHttpAgent全部内容，更多细节可以自己翻看源码。接着探究另一个重点类：ClientWorker



3、ClientWorker
开局有惊喜，首先来看其构造方法：
```
public ClientWorker(final HttpAgent agent, final ConfigFilterChainManager configFilterChainManager) {
        this.agent = agent;
        this.configFilterChainManager = configFilterChainManager;
 
        executor = Executors.newScheduledThreadPool(1, new ThreadFactory() {
            @Override
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r);
                t.setName("com.alibaba.nacos.client.Worker." + agent.getName());
                t.setDaemon(true);
                return t;
            }
        });
 
        executorService = Executors.newCachedThreadPool(new ThreadFactory() {
            @Override
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r);
                t.setName("com.alibaba.nacos.client.Worker.longPolling" + agent.getName());
                t.setDaemon(true);
                return t;
            }
        });
 
        executor.scheduleWithFixedDelay(new Runnable() {
            public void run() {
                try {
                    checkConfigInfo();
                } catch (Throwable e) {
                    LOGGER.error("[" + agent.getName() + "] [sub-check] rotate check error", e);
                }
            }
        }, 1L, 10L, TimeUnit.MILLISECONDS);
    }
```
* 初始化两个线程池
* 通过一个定时线程池每间隔10毫秒去检查一次configInfo.这个信息很重要，回答了配置信息到底是由客户端主动拉去还是由服务端主动推送。这里也需要考虑在客户端众多的情况下服务端怎样抗住这些不断轮询的拉取请求。
回到最初的一段代码：configService.getConfig(dataId, group, 5000),一路跟踪下来我们可以在ClIENTWorker里面找到一个方法：getServerConfig
```
public String getServerConfig(String dataId, String group, String tenant, long readTimeout)
        throws NacosException {
        if (StringUtils.isBlank(group)) {
            group = Constants.DEFAULT_GROUP;
        }

        HttpResult result = null;
        try {
            List<String> params = null;
            if (StringUtils.isBlank(tenant)) {
                params = Arrays.asList("dataId", dataId, "group", group);
            } else {
                params = Arrays.asList("dataId", dataId, "group", group, "tenant", tenant);
            }
            result = agent.httpGet(Constants.CONFIG_CONTROLLER_PATH, null, params, agent.getEncode(), readTimeout);
        } catch (IOException e) {
            String message = String.format(
                "[%s] [sub-server] get server config exception, dataId=%s, group=%s, tenant=%s", agent.getName(),
                dataId, group, tenant);
            LOGGER.error(message, e);
            throw new NacosException(NacosException.SERVER_ERROR, e.getMessage());
        }

        switch (result.code) {
            case HttpURLConnection.HTTP_OK:
                LocalConfigInfoProcessor.saveSnapshot(agent.getName(), dataId, group, tenant, result.content);
                return result.content;
            case HttpURLConnection.HTTP_NOT_FOUND:
                LocalConfigInfoProcessor.saveSnapshot(agent.getName(), dataId, group, tenant, null);
                return null;
            case HttpURLConnection.HTTP_CONFLICT: {
                LOGGER.error(
                    "[{}] [sub-server-error] get server config being modified concurrently, dataId={}, group={}, "
                        + "tenant={}", agent.getName(), dataId, group, tenant);
                throw new NacosException(NacosException.CONFLICT,
                    "data being modified, dataId=" + dataId + ",group=" + group + ",tenant=" + tenant);
            }
            case HttpURLConnection.HTTP_FORBIDDEN: {
                LOGGER.error("[{}] [sub-server-error] no right, dataId={}, group={}, tenant={}", agent.getName(), dataId,
                    group, tenant);
                throw new NacosException(result.code, result.content);
            }
            default: {
                LOGGER.error("[{}] [sub-server-error]  dataId={}, group={}, tenant={}, code={}", agent.getName(), dataId,
                    group, tenant, result.code);
                throw new NacosException(result.code,
                    "http error, code=" + result.code + ",dataId=" + dataId + ",group=" + group + ",tenant=" + tenant);
            }
        }
    }
```
1. 调用HttpAgent的httpGet方法
1. 对结果的响应码进行判断
1. 调用 com.alibaba.nacos.client.config.impl.LocalConfigInfoProcessor#saveSnapshot
1. 将配置文件写到磁盘，路径为： File tmp = new File(LOCAL_SNAPSHOT_PATH, envName + "_nacos");
这里有一段很不错的利用FileChannel写文件的代码案例，可以参考：
```
 /**
     * write file content
     *
     * @param file        file
     * @param content     content
     * @param charsetName charsetName
     * @return whether write ok
     * @throws IOException IOException
     */
    public static Boolean writeFileContent(File file, String content,
                                           String charsetName) throws IOException {
        if (!file.exists()) {
            boolean isCreateOk = file.createNewFile();
            if (!isCreateOk) {
                return false;
            }
        }
        FileChannel channel = null;
        FileLock lock = null;
        RandomAccessFile raf = null;
        try {
            raf = new RandomAccessFile(file, "rw");
            channel = raf.getChannel();
            int i = 0;
            do {
                try {
                    lock = channel.tryLock();
                } catch (Exception e) {
                    ++i;
                    if (i > RETRY_COUNT) {
                        LOGGER.error("write {} fail;retryed time:{}",
                            file.getName(), i);
                        throw new IOException("write " + file.getAbsolutePath()
                            + " conflict");
                    }
                    sleep(SLEEP_BASETIME * i);
                    LOGGER.warn("write {} conflict;retry time:{}", file.getName(),
                        i);
                }
            } while (null == lock);

            ByteBuffer sendBuffer = ByteBuffer.wrap(content
                .getBytes(charsetName));
            while (sendBuffer.hasRemaining()) {
                channel.write(sendBuffer);
            }
            channel.truncate(content.length());
        } catch (FileNotFoundException e) {
            throw new IOException("file not exist");
        } finally {
            if (lock != null) {
                try {
                    lock.release();
                    lock = null;
                } catch (IOException e) {
                    LOGGER.warn("close wrong", e);
                }
            }
            if (channel != null) {
                try {
                    channel.close();
                    channel = null;
                } catch (IOException e) {
                    LOGGER.warn("close wrong", e);
                }
            }
            if (raf != null) {
                try {
                    raf.close();
                    raf = null;
                } catch (IOException e) {
                    LOGGER.warn("close wrong", e);
                }
            }

        }
        return true;
    }
```

继续学习 checkConfigInfo的代码，这个也是关键。前面还记得有一个每10毫秒执行的一次方法嘛？ 执行的方法体就是下面的一段代码
```
 public void checkConfigInfo() {
        // 分任务
        int listenerSize = cacheMap.get().size();
        // 向上取整为批数
        int longingTaskCount = (int)Math.ceil(listenerSize / ParamUtil.getPerTaskConfigSize());
        if (longingTaskCount > currentLongingTaskCount) {
            for (int i = (int)currentLongingTaskCount; i < longingTaskCount; i++) {
                // 要判断任务是否在执行 这块需要好好想想。 任务列表现在是无序的。变化过程可能有问题
                executorService.execute(new LongPollingRunnable(i));
            }
            currentLongingTaskCount = longingTaskCount;
        }
    }
```
先来看看这个方法设及到几个类变量：
1. AtomicReference<Map<String, CacheData>> cacheMap = new AtomicReference<Map<String, CacheData>>(new HashMap<String, CacheData>());
2. private double currentLongingTaskCount = 0;通过全局搜索发现currentLongingTaskCount 仅仅在这个方法中出现过，而他的值又是被 cacheMap影响的。cacheMap则出现了很多次。
3. 还有一个点：就是这个方法有一个if条件，如果不满足的化是会被截断的。并不是我最开始想的没10毫秒请求一次server获取配置的更新信息。
通过上面的分析，我们可以发现cacheMap将会是一个重要的入口，通过跟踪代码的调用链我们会发现如下一段代码，方法名：CacheData addCacheDataIfAbsent(String dataId, String group)。然后继续追踪可以知道，这个方法的出发入口是 configService.addListener(dataId, group, new Listener())

```
 public CacheData addCacheDataIfAbsent(String dataId, String group) {
        CacheData cache = getCache(dataId, group);
        if (null != cache) {
            return cache;
        }

        String key = GroupKey.getKey(dataId, group);
        cache = new CacheData(configFilterChainManager, agent.getName(), dataId, group);

        synchronized (cacheMap) {
            CacheData cacheFromMap = getCache(dataId, group);
            // multiple listeners on the same dataid+group and race condition,so double check again
            //other listener thread beat me to set to cacheMap
            if (null != cacheFromMap) {
                cache = cacheFromMap;
                //reset so that server not hang this check
                cache.setInitializing(true);
            } else {
                int taskId = cacheMap.get().size() / (int)ParamUtil.getPerTaskConfigSize();
                cache.setTaskId(taskId);
            }

            Map<String, CacheData> copy = new HashMap<String, CacheData>(cacheMap.get());
            copy.put(key, cache);
            cacheMap.set(copy);
        }

        LOGGER.info("[{}] [subscribe] {}", agent.getName(), key);

        MetricsMonitor.getListenConfigCountMonitor().set(cacheMap.get().size());

        return cache;
    }
```
* 先从缓存获取，如果存在直接返回。
* 初始化一个CacheData cache。
* 进入加锁模块，这里会进行二次缓存检测。之所以要二次检测的原因是因为缓存是一个共享变量存在多线程操作。
* 如果缓存不为空，则将缓存的值赋值给cache，某则直接初始化一个 Map<String, CacheData> copy，设置key为datatId\group\tenant,值为前面初始化的CacheData。这里有一个疑惑就是CacheData cache只是单纯的new,根据其构造函数发现是有可能存在content内容为空的情况的。
* 将cachaData存入 cacheMap



