package com.dogoo.inventory.repository;

import com.dogoo.inventory.entity.Stock;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface StockRepository extends JpaRepository<Stock, Long> {
    Optional<Stock> findBySku(String sku);
}
