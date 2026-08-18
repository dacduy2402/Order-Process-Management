package com.dogoo.product.readmodel;

import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;

import java.util.List;

public interface ProductSearchRepository extends ElasticsearchRepository<ProductReadDocument, Long> {
    List<ProductReadDocument> findByNameContainingIgnoreCase(String keyword);
}
