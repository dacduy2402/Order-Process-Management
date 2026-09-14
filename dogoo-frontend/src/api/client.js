import { message } from 'antd';

const TOKEN_KEY = 'jwt';
const USER_KEY = 'dogoo-user';

export function getToken() {
  return localStorage.getItem(TOKEN_KEY);
}

export function setSession(authData) {
  localStorage.setItem(TOKEN_KEY, authData.token);
  localStorage.setItem(USER_KEY, JSON.stringify(authData));
}

export function clearSession() {
  localStorage.removeItem(TOKEN_KEY);
  localStorage.removeItem(USER_KEY);
}

export function getUser() {
  const raw = localStorage.getItem(USER_KEY);
  if (!raw) return null;
  try {
    return JSON.parse(raw);
  } catch {
    clearSession();
    return null;
  }
}

const API_BASE_URL = 'http://localhost:8080';

export async function apiFetch(path, options = {}) {
  const token = getToken();
  const headers = {
    'Content-Type': 'application/json',
    ...(options.headers || {})
  };

  if (token) {
    headers.Authorization = `Bearer ${token}`;
  }

  try {
    const response = await fetch(`${API_BASE_URL}${path}`, { ...options, headers });
    const text = await response.text();
    const body = text ? JSON.parse(text) : null;

    if (response.status === 401) {
      clearSession();
      message.error('Session expired or JWT is invalid. Please login again.');
      return { success: false, message: 'Unauthorized', data: null, status: 401 };
    }

    if (!response.ok && !body) {
      return { success: false, message: `HTTP ${response.status}`, data: null, status: response.status };
    }

    return body;
  } catch (error) {
    message.error(`Network error: ${error.message}`);
    return { success: false, message: error.message, data: null };
  }
}
