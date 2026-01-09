package com.str.producer.backend.services;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.protocol.types.Field;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

@Service
@Slf4j // para logs
public class StringProducerServices {

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    public void sendMessages(String message, Integer partition){
        // al enviar a un partition en especifico la key puede ser null
        kafkaTemplate.send("str-topic", partition, null, message).
                whenComplete((result, ex) -> {
                    logResult(message, result, ex);
        });
    }

    public void sendMessagesWPartition(String message){
        // al enviar a un partition en especifico la key puede ser null
        kafkaTemplate.send("str-topic", message).
                whenComplete((result, ex) -> {

                });
    }

    private void logResult(String message, SendResult<String, String> result, Throwable ex){
        if(ex != null){
            log.error("Error. Al momento de enviar el mensaje: {}", ex.getMessage());
        }
        log.info("Mensaje enviado exitosamente!. A la partition: {}, offset: {}. \nCon mensaje: {}",
                result.getRecordMetadata().partition(),
                result.getRecordMetadata().offset(),
                message);
    }
}
