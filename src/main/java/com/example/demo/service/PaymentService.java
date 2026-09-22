package com.example.demo.service;

import com.example.demo.entity.Payment;
import com.example.demo.repository.PaymentRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private final PaymentRepository paymentRepository;

    public PaymentService(PaymentRepository paymentRepository) {
        this.paymentRepository = paymentRepository;
    }

    @Transactional
    public void processPayment(String paymentId) {

        System.out.println("Starting transaction");

        Payment payment1 = new Payment("Payment-6001");
        paymentRepository.save(payment1);

        System.out.println("Payment-6001 saved");

        Payment payment2 = new Payment("Payment-6002");
        paymentRepository.save(payment2);

        System.out.println("Payment-6002 saved");

        throw new RuntimeException("TEST ROLLBACK");
    }
    // @Transactional
    // public void processPayment(String paymentId) {
    // System.out.println("Checking payment: " + paymentId);
    // if (paymentRepository.findByPaymentId(paymentId).isPresent()) {
    // System.out.println("Payment already exists: " + paymentId);
    // return;
    // }
    // Payment payment = new Payment(paymentId);
    // paymentRepository.save(payment);
    // System.out.println("Payment saved: " + paymentId);
    // throw new RuntimeException("TEST ROLLBACK");
    // }
}
// public class PaymentService {

// private final PaymentRepository paymentRepository;

// public PaymentService(PaymentRepository paymentRepository) {
// this.paymentRepository = paymentRepository;
// }
// public void processPayment(String paymentId) {
// System.out.println("Checking payment: " + paymentId);
// if (paymentRepository.findByPaymentId(paymentId).isPresent()) {
// System.out.println("Payment already exists: " + paymentId);
// return;
// }

// Payment payment = new Payment(paymentId);
// paymentRepository.save(payment);
// System.out.println("Payment saved: " + paymentId);
// }
// }

// package com.example.demo.service;

// import com.example.demo.entity.Payment;
// import com.example.demo.repository.PaymentRepository;
// import org.springframework.stereotype.Service;

// @Service
// public class PaymentService {

// private final PaymentRepository paymentRepository;

// public PaymentService(PaymentRepository paymentRepository) {
// this.paymentRepository = paymentRepository;
// }

// public void processPayment(String paymentId) {

// System.out.println("Saving payment directly: " + paymentId);

// Payment payment = new Payment(paymentId);

// paymentRepository.save(payment);

// System.out.println("Payment saved: " + paymentId);
// }
// }