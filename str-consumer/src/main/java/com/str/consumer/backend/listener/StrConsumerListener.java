package com.str.consumer.backend.listener;

import lombok.extern.log4j.Log4j2;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.stereotype.Component;

@Component
@Log4j2
@EnableKafka
public class StrConsumerListener {

    @KafkaListener(groupId = "group-0",
            topicPartitions = @TopicPartition(topic = "str-topic", partitions = {"0"}),
            containerFactory = "validMessageContainerFactory")
    public void listener0(String message){
        log.info("listener0");
        log.info("LISTENER0 ::: RECIBIENDO UN MENSAJE {}", message);
    }

    @KafkaListener(groupId = "group-1",
            topicPartitions = @TopicPartition(topic = "str-topic", partitions = {"1"}),
            containerFactory = "validMessageContainerFactory")
    public void listener1(String message){
        log.info("listener1");
        log.info("LISTENER1 ::: RECIBIENDO UN MENSAJE {}", message);
    }

    @KafkaListener(groupId = "group-0",
            topicPartitions = @TopicPartition(topic = "str-topic", partitions = {"0"}),
            containerFactory = "validMessageContainerFactory")
    public void listener2(String message){
        log.info("listener2");
        log.info("LISTENER2 ::: RECIBIENDO UN MENSAJE {}", message);
    }

    @KafkaListener(groupId = "group-0", topics = "str-topic", containerFactory = "validMessageContainerFactory")
    public void listener3(String message){
        log.info("listener3");
        log.info("LISTENER3 ::: RECIBIENDO UN MENSAJE {}", message);
    }



}
