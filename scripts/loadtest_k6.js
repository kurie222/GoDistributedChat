import http from "k6/http";
import { check, sleep } from "k6";

export const options = {
  stages: [
    { duration: "30s", target: 50 },
    { duration: "60s", target: 200 },
    { duration: "30s", target: 0 },
  ],
  thresholds: {
    http_req_duration: ["p(95)<200"],
    http_req_failed: ["rate<0.01"],
  },
};

const scheduler = __ENV.SCHEDULER || "http://127.0.0.1:8080";
const usernamePrefix = __ENV.USER_PREFIX || "load_user_";
const password = __ENV.PASSWORD || "123456";

export default function () {
  const uid = `${usernamePrefix}${__VU}_${__ITER}`;
  const registerPayload = JSON.stringify({ username: uid, password });
  const registerRes = http.post(`${scheduler}/register`, registerPayload, {
    headers: { "Content-Type": "application/json" },
  });
  check(registerRes, {
    "register status is 200 or 400": (r) => r.status === 200 || r.status === 400,
  });

  const loginPayload = JSON.stringify({ username: uid, password });
  const loginRes = http.post(`${scheduler}/login`, loginPayload, {
    headers: { "Content-Type": "application/json" },
  });
  check(loginRes, {
    "login status 200": (r) => r.status === 200,
  });

  sleep(1);
}
