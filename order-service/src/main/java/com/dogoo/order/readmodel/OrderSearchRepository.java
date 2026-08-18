package com.dogoo.order.readmodel;

import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;

public interface OrderSearchRepository extends ElasticsearchRepository<OrderReadDocument, Long> {
}
