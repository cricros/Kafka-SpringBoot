package com.str.producer.backend.controller;

import com.str.producer.backend.services.StringProducerServices;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/producer")
public class StringProducerController {

    @Autowired
    private StringProducerServices stringProducerServices;

    @PostMapping("/sendMessage/{partition}")
    public ResponseEntity<?> sendMessage(
            @RequestBody String message,  // asi declaramos que el endpoint requiere un body para funcionar
            @PathVariable Integer partition // para que podamos definir a que partition va
    ){
        stringProducerServices.sendMessages(message, partition);
        return ResponseEntity.status(HttpStatus.OK).build();
    }

    // creando otro endpoint para que se mande el mensaje a la partition de manera automatica
    @PostMapping("/sendMessage")
    public ResponseEntity<?> sendMessageWPartition(
            @RequestBody String message  // asi declaramos que el endpoint requiere un body para funcionar
    ){
        stringProducerServices.sendMessagesWPartition(message);
        return ResponseEntity.status(HttpStatus.OK).build();
    }

}
