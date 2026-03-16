import http from "k6/http";
import ws from "k6/ws";
import { check, sleep } from "k6";
import { Counter, Rate, Trend } from "k6/metrics";

const wsConnectSuccess = new Rate("ws_connect_success");
const wsAckRate = new Trend("ws_ack_rate");
const wsSentMessages = new Counter("ws_sent_messages");
const wsAckMessages = new Counter("ws_ack_messages");

const scheduler = __ENV.SCHEDULER || "http://127.0.0.1:8080";
const usernamePrefix = __ENV.USER_PREFIX || "ws_load_user_";
const password = __ENV.PASSWORD || "123456";
const mode = __ENV.MODE || "single_message";
const groupID = Number(__ENV.GROUP_ID || "1");
const messagesPerConn = Number(__ENV.MSG_PER_CONN || "20");
const sendIntervalMs = Number(__ENV.SEND_INTERVAL_MS || "100");
const settleMs = Number(__ENV.SETTLE_MS || "1500");

export const options = {
  stages: [
    { duration: "30s", target: 20 },
    { duration: "60s", target: 100 },
    { duration: "30s", target: 0 },
  ],
  thresholds: {
    checks: ["rate>0.99"],
    http_req_failed: ["rate<0.01"],
    ws_connect_success: ["rate>0.99"],
    ws_ack_rate: ["p(95)>0.80"],
  },
};

function registerAndLogin(username) {
  const headers = { "Content-Type": "application/json" };
  const registerPayload = JSON.stringify({ username, password });
  const registerRes = http.post(`${scheduler}/register`, registerPayload, { headers });
  check(registerRes, {
    "register status is 200 or 400": (r) => r.status === 200 || r.status === 400,
  });

  const loginPayload = JSON.stringify({ username, password });
  const loginRes = http.post(`${scheduler}/login`, loginPayload, { headers });
  const ok = check(loginRes, { "login status is 200": (r) => r.status === 200 });
  if (!ok) {
    return null;
  }
  return loginRes.json();
}

function buildWSURL(wsEndpoint, userID, token) {
  const sep = wsEndpoint.includes("?") ? "&" : "?";
  return `${wsEndpoint}${sep}user_id=${userID}&token=${token}`;
}

export default function () {
  const username = `${usernamePrefix}${__VU}_${__ITER}`;
  const loginData = registerAndLogin(username);
  if (!loginData) {
    sleep(1);
    return;
  }

  const userID = loginData.user_id;
  const token = loginData.token;
  const wsEndpoint = loginData.ws_endpoint;
  const wsURL = buildWSURL(wsEndpoint, userID, token);

  const res = ws.connect(wsURL, {}, function (socket) {
    let sent = 0;
    let acked = 0;

    socket.on("open", () => {
      socket.setInterval(() => {
        if (sent >= messagesPerConn) {
          return;
        }
        const payload = {
          event_type: mode,
          payload: {
            body: `k6-${__VU}-${__ITER}-${sent}`,
            ts: Date.now(),
          },
        };
        if (mode === "group_message") {
          payload.group_id = groupID;
        } else {
          // 单聊模式下发给自己，便于无额外准备即可压测链路
          payload.to_user = userID;
        }
        socket.send(JSON.stringify(payload));
        sent += 1;
        wsSentMessages.add(1);

        if (sent === messagesPerConn) {
          socket.setTimeout(() => {
            socket.close();
          }, settleMs);
        }
      }, sendIntervalMs);
    });

    socket.on("message", (raw) => {
      try {
        const msg = JSON.parse(raw);
        if (msg.event_type === "ack" && msg.ack === true) {
          acked += 1;
          wsAckMessages.add(1);
        }
      } catch (_) {
        // 忽略非 JSON 消息
      }
    });

    socket.on("close", () => {
      const rate = sent > 0 ? acked / sent : 0;
      wsAckRate.add(rate);
    });
  });

  wsConnectSuccess.add(res && res.status === 101);
  check(res, { "websocket upgrade status is 101": (r) => r && r.status === 101 });
}
