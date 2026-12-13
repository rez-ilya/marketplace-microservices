import http from 'k6/http';
import { check, sleep } from 'k6';
import exec from 'k6/execution';

const base = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const json = { 'Content-Type': 'application/json' };

export const options = {
  stages: [
    { duration: '10s', target: 20 },
    { duration: '20s', target: 20 },
    { duration: '10s', target: 50 },
    { duration: '20s', target: 50 },
    { duration: '10s', target: 100 },
    { duration: '40s', target: 100 },
    { duration: '10s', target: 0 },
  ],
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    'http_req_failed{phase:load}': ['rate<0.01'],
    'checks{phase:load}': ['rate>0.99'],
  },
};

export function setup() {
  const account = { email: `load-${Date.now()}@example.com`, password: 'lr9_load_demo' };
  const response = http.post(`${base}/auth/register`, JSON.stringify(account), {
    headers: json, tags: { phase: 'setup', name: 'register' },
  });
  if (response.status !== 201) throw new Error(`Регистрация: ${response.status} ${response.body}`);
  return account;
}

export default function (account) {
  const login = http.post(`${base}/auth/login`, JSON.stringify(account), {
    headers: json, tags: { phase: 'load', name: 'login' },
  });
  if (check(login, { 'login HTTP 200': (r) => r.status === 200 }, { phase: 'load' })) {
    const headers = { ...json, Authorization: `Bearer ${login.json('access_token')}` };
    const catalog = http.get(`${base}/catalog/products?ids=5`, {
      headers, tags: { phase: 'load', name: 'catalog' },
    });
    if (check(catalog, { 'catalog HTTP 200': (r) => r.status === 200 }, { phase: 'load' })) {
      const products = catalog.json('products');
      if (!products || !products.length) throw new Error('В PostgreSQL нет тестового товара с id=5');
      const body = JSON.stringify({ items: [{ productId: products[0].id, quantity: 1 }] });
      const order = http.post(`${base}/orders`, body, {
        headers: { ...headers, 'Idempotency-Key': `${account.email}-${exec.scenario.iterationInTest}` },
        tags: { phase: 'load', name: 'create_order' },
      });
      check(order, { 'order HTTP 201': (r) => r.status === 201 }, { phase: 'load' });
    }
  }
  sleep(1);
}
