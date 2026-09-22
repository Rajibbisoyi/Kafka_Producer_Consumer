package com.example.demo.entity;
import jakarta.persistence.*;
@Entity
@Table(name = "payments")
public class Payment {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true)
    private String paymentId;
    public Payment() {
    }
    public Payment(String paymentId) {
        this.paymentId = paymentId;
    }
    public Long getId() {
        return id;
    }
    public String getPaymentId() {
        return paymentId;
    }
    public void setPaymentId(String paymentId) {
        this.paymentId = paymentId;
    }
}