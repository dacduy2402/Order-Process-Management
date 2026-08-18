package com.dogoo.inventory.entity;

import jakarta.persistence.*;
import lombok.Data;

/**
 * Stock entity: quản lý tồn kho theo SKU.
 */
@Entity
@Table(name = "stock")
@Data
public class Stock {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(unique = true, nullable = false)
    private String sku;

    @Column(nullable = false)
    private Integer quantity = 0;

    @Version
    private Long version;  // Optimistic locking chống race condition
}
