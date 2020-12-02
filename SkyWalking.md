## Overview
SkyWalking主要提供了对 service、service instance、endpoint三个维度的监控统计。
通过SkyWalking，用户可以了解服务和端点之间的拓扑关系，查看每个服务/服务实例/端点的指标并设置警报规则。
## Architecture
[架构图](https://github.com/apache/skywalking/blob/v8.3.0/docs/en/concepts-and-designs/overview.md)
* skywalking主要由四个部分组成：Probes, Platform backend, Storage and UI.
* Probes：数据收集平台（探针）
* Platform backend：实现数据的分析聚合得到相应的指标
* Storage:数据存储
* UI：数据展示

## Design Goals
* Keep Observability:无论目标系统如何部署，SkyWalking都可以提供一种解决方案或集成方式来保持其可观察性。 基于此，SkyWalking提供了几种运行时表单和探针。
* Topology, Metrics and Trace Together：通过拓扑图来分析分布式系统中各系统间的关系，同时保持对系统的监控追踪
* Light Weight：1) 探针的高可用，通过grpc进行通信。2) 数据分析和可视化平台，Skywalking避免了使用大数据技术栈，取而代之的部署方便轻量级的技术栈。
* Pluggable：提供许多可插拔的功能
* Portability： SkyWalking can run in multiple environments, including: (1) Use traditional register center like eureka. (2) Use RPC framework including service discovery, like Spring Cloud, Apache Dubbo. (3) Use Service Mesh in modern infrastructure. (4) Use cloud services. (5) Across cloud deployment. SkyWalking should run well in all these cases.
* Interop：可以和其他的APM进行互相操作。

## Probe Introduction
在SkyWalking中，以agent或者SDK的方式集成到目标系统中，他们的功能主要是负责手机数据和链路追踪。
在Skywalking中，主要分了三种类型的Probe
* Language based native agent：类似于Java agent语言注入，直接注入目标服务的代码。另外一种是基于服务本身提供的钩子函数或者拦截器。
* Service Mesh probe： Service Mesh probe collects data from sidecar, control panel in service mesh or proxy. In old days, proxy is only used as ingress of the whole cluster, but with the Service Mesh and sidecar, now we can do observe based on that.
* 3rd-party instrument library：
默认情况下，基于语言的本机代理和第三方工具库都将分布式跟踪发送到后端，然后对这些跟踪进行分析和汇总。 跟踪状态意味着，后端将这些跟踪视为类似于日志的东西，只保存它们，并在跟踪和指标之间建立链接，例如跟踪属于哪个端点和服务？


## What does Auto Instrument mean?
自动化大部分情况下是基于vm的语言。
agents:They say don't need to change any single line of codes.
上面的话即是对的也是错的，对于用户来说的确是代码无侵入的。但是实际上他还是改变了真是代码的字节码文件而实现的功能增强。

### 会有哪些限制呢？
* In process propagation possible in most cases:像一些主要用于业务逻辑开发的语言，例如java、.net等等。他们都是一个请求一个线程，这使得传播可以基于线程ID和堆栈模块来确保上下文是安全的。
* Just effect frameworks or libraries：由于代理更改了代码，因此这也意味着代理插件开发人员已经知道了这些代码。 因此，在这种探针中总有一个受支持的列表。[SkyWalking Java agent supported list.](https://github.com/apache/skywalking/blob/v8.3.0/docs/en/setup/service-agent/java-agent/Supported-list.md)
* Across thread can't be supported all the time：就像我们在流程传播中所说的那样，每个请求中的大多数代码都在单个线程中运行，尤其是业务代码。 但是在其他一些情况下，它们在不同的线程中执行任务，例如作业分配，任务池或批处理。 或某些语言提供协程或类似Goroutine之类的东西，那么开发人员可以以很少的负载运行异步进程，甚至可以鼓励这样做。 在这些情况下，将面临问题。

## Manual instrument SDK
暂时忽略，目前我们用不到

## Service Mesh Probe
### What is Service Mesh?
> The term service mesh is often used to describe the network of microservices that make up such applications and the interactions between them. As a service mesh grows in size and complexity, it can become harder to understand and manage. Its requirements can include discovery, load balancing, failure recovery, metrics, and monitoring, and often more complex operational requirements such as A/B testing, canary releases, rate limiting, access control, and end-to-end authentication.

### Where does the probe collect data from ?
[lstio Mesh](https://camo.githubusercontent.com/64259fdf273658bf082e46613a153c793412e822670fd4a45bbe84b2296804c4/68747470733a2f2f697374696f2e696f2f6c61746573742f646f63732f6f70732f6465706c6f796d656e742f6172636869746563747572652f617263682e737667)
Service Mesh探针从每个请求收集遥测数据，因此它知道源，目的地，端点，延迟和状态。 通过这些，后端可以通过将这些调用组合为行，并通过它们的传入请求将每个节点的度量组合起来，从而告诉整个拓扑图。 后端从解析跟踪数据中请求相同的指标数据。 因此，正确的表达是：服务网格度量标准是精确的度量标准，即跟踪解析器生成的内容。 他们是一样的。

## 这里介绍安装 java agent的步骤
[java agent 安装教程](https://github.com/apache/skywalking/blob/v8.3.0/docs/en/setup/service-agent/java-agent/README.md#notice)



