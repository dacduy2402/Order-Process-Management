package com.dogoo.invoice.entity;

import jakarta.persistence.*;
import lombok.Data;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "invoices")
@Data
public class Invoice {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(unique = true, nullable = false)
    private String invoiceCode;

    @Column(nullable = false)
    private Long orderId;

    private BigDecimal amount;
    private Instant createdAt = Instant.now();
}
