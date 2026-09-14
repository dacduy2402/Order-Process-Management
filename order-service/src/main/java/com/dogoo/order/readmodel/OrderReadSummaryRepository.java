package com.dogoo.order.readmodel;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface OrderReadSummaryRepository extends JpaRepository<OrderReadSummary, Long> {

    List<OrderReadSummary> findByCustomerIdOrderByCreatedAtDesc(Long customerId);
}
