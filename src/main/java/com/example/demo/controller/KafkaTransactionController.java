package com.example.demo.controller;

import com.example.demo.service.KafkaTransactionDemo;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class KafkaTransactionController {

    private final KafkaTransactionDemo transactionDemo;

    public KafkaTransactionController(
            KafkaTransactionDemo transactionDemo) {
        this.transactionDemo = transactionDemo;
    }

    @PostMapping("/transaction/success")
    public String success() {

        transactionDemo.successfulTransaction();

        return "Transaction committed";
    }

    @PostMapping("/transaction/fail")
    public String fail() {

        transactionDemo.failedTransaction();

        return "Transaction committed";
    }
}