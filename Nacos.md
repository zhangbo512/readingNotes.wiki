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
初始化两个线程池
通过一个定时线程池每间隔10毫秒去检查一次configInfo.这个信息很重要，回答了配置信息到底是由客户端主动拉去还是由服务端主动推送。这里也需要考虑在客户端众多的情况下服务端怎样抗住这些不断轮询的拉取请求。
