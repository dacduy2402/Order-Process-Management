import { apiFetch } from './client';

export function seedStock(payload) {
  return apiFetch('/api/inventory/stock', {
    method: 'POST',
    body: JSON.stringify(payload)
  });
}

export function getStock(sku) {
  return apiFetch(`/api/inventory/stock/${encodeURIComponent(sku)}`);
}
