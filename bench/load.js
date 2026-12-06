import http from "k6/http";
import { check } from "k6";
import { Trend } from "k6/metrics";

const profile = __ENV.PROFILE || "healthy";
const base = __ENV.GATEWAY_URL || "http://localhost:3000";
const firstByte = new Trend("stream_first_byte_ms", true);
const firstContent = new Trend("gateway_first_content_ms", true);

export const options = {
  scenarios: {
    chat: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 15),
      timeUnit: "1s",
      duration: __ENV.DURATION || "15s",
      preAllocatedVUs: 6,
      maxVUs: 25,
    },
  },
  thresholds: { checks: ["rate>0.99"], dropped_iterations: ["count==0"] },
  summaryTrendStats: ["avg", "med", "p(95)", "p(99)", "max"],
};

export function setup() {
  if (!__ENV.GATEWAY_KEY) throw new Error("Set GATEWAY_KEY");
  if (profile !== "healthy" && profile !== "degraded") throw new Error("Invalid PROFILE");
}

export default function () {
  const stream = __ITER % 2 === 0;
  const result = http.post(
    `${base}/v1/chat/completions`,
    JSON.stringify({
      model: "gateway-chat",
      stream,
      messages: [{ role: "user", content: profile }],
    }),
    {
      headers: {
        Authorization: `Bearer ${__ENV.GATEWAY_KEY}`,
        "Content-Type": "application/json",
      },
    },
  );
  const text = profile === "healthy" ? "primary" : "fallback";
  check(result, {
    "received expected provider result": (response) => response.status === 200
      && (stream ? response.body.includes(`"content":"${text}"`) && response.body.includes("data: [DONE]")
        : response.json("choices.0.message.content") === text),
  });
  if (stream && result.status === 200) {
    firstByte.add(result.timings.waiting);
    const timing = /^first-content;dur=(\d+(?:\.\d+)?)$/.exec(result.headers["Server-Timing"] || "");
    if (check(timing, { "reported time to first content": (value) => value !== null })) {
      firstContent.add(Number(timing[1]));
    }
  }
}
