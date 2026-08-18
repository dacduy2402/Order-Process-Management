package com.dogoo.inventory.readmodel;

import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;

public interface StockSearchRepository extends ElasticsearchRepository<StockReadDocument, String> {
}
