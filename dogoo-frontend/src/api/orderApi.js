import { apiFetch } from './client';

export function createOrder(payload) {
  return apiFetch('/api/orders', {
    method: 'POST',
    body: JSON.stringify(payload)
  });
}

export function getOrder(orderId) {
  return apiFetch(`/api/orders/${orderId}`);
}
