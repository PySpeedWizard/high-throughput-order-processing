import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const responseStatusCounter = new Counter('response_status_codes');

let failureSamples = 0;

export const options = {
    vus: 200,
    duration: '5m',

    thresholds: {
        http_req_failed: ['rate<0.01'],
        http_req_duration: ['p(95)<100'],
        checks: ['rate>0.99'],
    },
};

export default function () {
    const payload = JSON.stringify({
        customerId: 'CUST-LOAD-TEST',
        productName: 'Keyboard',
        quantity: 1,
    });

    const response = http.post(
        'http://localhost:8082/api/orders',
        payload,
        {
            headers: {
                'Content-Type': 'application/json',
            },
        }
    );

    // Track actual HTTP response status codes
    responseStatusCounter.add(1, {
        status: String(response.status),
    });

    const statusCheck = check(response, {
        'status is 201': (r) => r.status === 201,
    });

    // Print a limited number of failure samples per VU
    if (!statusCheck && failureSamples < 2) {
        failureSamples++;

        console.error(
            `Unexpected status: ${response.status}, ` +
            `body: ${String(response.body).substring(0, 300)}`
        );
    }
}