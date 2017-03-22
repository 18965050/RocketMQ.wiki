## Namesrv

Namesrv在RocketMQ中的作用相较于zk在Kafka中的地位大幅降低, 其并不做master broker挂掉后的选举操作, 以及消息元数据信息的存储, 而仅仅用于对broker的管理(包括主从broker)以及mqadmin工具的命令操作

### 主要类说明
- NamesrvStartup: 启动类
- NamesrvConfig: 配置参数类
- NettyServerConfig: Netty Server配置类
- NamesrvController: Namesrv生命周期管理类
- RouteInfoManager: 路由信息关联类. 这是很重要的一个类,里面包括topicQueueTable,brokerAddrTable,clusterAddrTable,brokerLiveTable,filterServerTable等重要信息
- DefaultRequestProcessor: 请求处理类

### 启动命令行参数说明:
-h: 显示使用信息
-p: 打印配置信息到控制台
-c <configFile>: 使用配置文件中的配置替换NamesrvConfig和NettyServerConfig中的配置 

### 启动流程
1. 如果命令参数中有'-c',则将配置文件中的配置加载到NamesrvConfig和NettyServerConfig中
2. 创建并初始化NamesrvController.加载${user.home}/namesrv/kvConfig.json配置文件到KvConfigManager中
3. 初始化NettyRemotingServer, 注册请求处理器(非集群测试为DefaultRequestProcessor)
4. 启动定时器,扫描并删除不活动的broker,打印kvConfig
5. 启动NettyRemotingServer