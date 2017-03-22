## 相关问答
- <font color="red">消息消费时是如何根据Tag来进行过滤的</font>

  消息落盘commitLog后, 会在consumeQueue文件中写入索引. 每个consumeQueue记录为20个字节. 格式为offset(8)+size(4)+tagsCode(8).消息者进行消息拉取时, 会带入订购信息subscriptionData. 由subscriptionData中的codeSet是否包含tagsCode来进行消息的过滤

- <font color="red">消息消费广播模式(BROADCASTING)是如何做到的</font>

   广播模式指的是每个consumer client不受同一consumerGroup中的其他cosumer影响, 能独立的对某一topic中的消息进行消费. 其实现的关键是使用LocalFileOffsetStore(集群模式使用的是RemoteBrokerOffsetStore). LocalFileOffsetStore针对每个consumer在`${user.home}/.rocketmq_offsets/${clientId}/${consumerGroup}`路径下生成offsets.json文件, 指明当前client的消费情况. 而RemoteBrokerOffsetStore是在broker上, 因此一个consumer client对consumeOffset的修改会影响到其他相同consumerGroup中consumer的消费

- <font color="red">如何做到消息顺序消费</font>

  rocketmq中, 消息存储在commitLog中不是顺序的, 但在topic的queue中(consumeQueue)中的记录是顺序记录的.消息的顺序消费包括两部分的内容: 一是消息顺序的发送时, 在consumeQueue中是顺序排序的.二是消息消费时, 应该针对topic的queueId来进行消费.  
  
  消息发送顺序需要实现MessageQueueSelector接口, 将顺序消息发送给某一个指定的topic-queueId. 如果不实现此接口, 默认使用MQFaultStrategy来对消息选择发送通道, 此策略类似于轮询的方式:对第一条消息随机选择一个发送通过, 后面的消息发送则循环进行轮询 

  消息消费时由于一个消费线程可能对应多个messageQueue,虽然每个messageQueue中取出的消息是顺序的, 但不同messageQueue中顺序则不能保证. 为了能尽量做到一个messageQueue中消息能消费完再消费另一个messageQueue, 建议consumer端的MessageListener实现MessageListenerOrderly接口, 这样会保证消息消费的服务为ConsumeMessageOrderlyService(而不是ConsumeMessageConcurrentlyService),此服务线程进行消费时会锁定messageQueue, 尽可能保证一个messageQueue中的消息消费完再消费另一个messageQueue. 当然, 最好的方式还是保持让consumer消费线程和messageQueue一致. 