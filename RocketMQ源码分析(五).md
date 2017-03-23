## 相关问答
- **消息消费时是如何根据Tag来进行过滤的**

  消息落盘commitLog后, 会在consumeQueue文件中写入索引. 每个consumeQueue记录为20个字节. 格式为offset(8)+size(4)+tagsCode(8).消息者进行消息拉取时, 会带入订购信息subscriptionData. 由subscriptionData中的codeSet是否包含tagsCode来进行消息的过滤

- **消息消费广播模式(BROADCASTING)是如何做到的**

   广播模式指的是每个consumer client不受同一consumerGroup中的其他cosumer影响, 能独立的对某一topic中的消息进行消费. 其实现的关键是使用LocalFileOffsetStore(集群模式使用的是RemoteBrokerOffsetStore). LocalFileOffsetStore针对每个consumer在`${user.home}/.rocketmq_offsets/${clientId}/${consumerGroup}`路径下生成offsets.json文件, 指明当前client的消费情况. 而RemoteBrokerOffsetStore是在broker上, 因此一个consumer client对consumeOffset的修改会影响到其他相同consumerGroup中consumer的消费

- **如何做到消息顺序消费**

  rocketmq中, 消息存储在commitLog中不是顺序的, 但在topic的queue中(consumeQueue)中的记录是顺序记录的.消息的顺序消费包括两部分的内容: 一是消息顺序的发送时, 在consumeQueue中是顺序排序的.二是消息消费时, 应该针对topic的queueId来进行消费.  
  
  消息发送顺序需要实现MessageQueueSelector接口, 将顺序消息发送给某一个指定的topic-queueId. 如果不实现此接口, 默认使用MQFaultStrategy来对消息选择发送通道, 此策略类似于轮询的方式:对第一条消息随机选择一个发送通过, 后面的消息发送则循环进行轮询 

  消息消费时由于一个消费线程可能对应多个messageQueue,虽然每个messageQueue中取出的消息是顺序的, 但不同messageQueue中顺序则不能保证. 为了能尽量做到一个messageQueue中消息能消费完再消费另一个messageQueue, 建议consumer端的MessageListener实现MessageListenerOrderly接口, 这样会保证消息消费的服务为ConsumeMessageOrderlyService(而不是ConsumeMessageConcurrentlyService),此服务线程进行消费时会锁定messageQueue, 尽可能保证一个messageQueue中的消息消费完再消费另一个messageQueue. 当然, 最好的方式还是保持让consumer消费线程和messageQueue一致. 

- **filterClass如何实现消息消费时的过滤**

  和tag进行消息消费过滤不同(tag是用来过滤发送的一类消息),filterClass可以实现消息更细粒度的过滤. 其实现流程如下:
  1. 启动FiltersrvStartup,其会往对应的broker注册自身的连接通道(信息被注册到broker的FilterServerManager.filterServerTable中),或也可以在broker配置文件中配置`filterServerNums`配置项, broker会对此配置项进行判断并以shell的方式启动filtersrv
  2. consumer消息消费时, 会注册`com.alibaba.rocketmq.common.filter.MessageFilter`接口实现类(注意, 不是`com.alibaba.rocketmq.store.MessageFilter`接口, 此接口用于对tag进行过滤),在consumer启动时会通过请求code(`RequestCode.REGISTER_MESSAGE_FILTER_CLASS`)将此源码上传给broker对应的filtersrv, 在filtersrv上进行源码的编译和加载
  3. consumer消息拉取时, 根据从broker中获取的TopicRouteData对象可以随机找到一条对应的filtersrv地址信息. 往此filtersrv发送消息拉取请求(`RequestCode.PULL_MESSAGE`)
  4. filtersrv中DefaultRequestProcessor.pullMessageForward()方法被触发, 其起到代理的作用, 一方面从broker中拉取消息信息, 另一方面通过自身的PullCallback构造对象对broker返回的消息进行filterClass的过滤, 并将过滤结果集返回给consumer

  简要流程如下:
  ![filterClass](attachment/img/5/filterClass.png)
  