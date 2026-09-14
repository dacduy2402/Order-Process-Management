import { apiFetch } from './client';

export function createProduct(payload) {
  return apiFetch('/api/products', {
    method: 'POST',
    body: JSON.stringify(payload)
  });
}

export function listProducts() {
  return apiFetch('/api/products');
}
