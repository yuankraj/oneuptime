process.env.ONEUPTIME_URL = "http://test.invalid";
process.env.ONEUPTIME_API_KEY = "test-key";
process.env.CLUSTER_NAME = "test-cluster";
process.env.LOG_LEVEL = "error";

const assert = require("node:assert/strict");
const http = require("node:http");
const { once } = require("node:events");
const { PassThrough } = require("node:stream");
const test = require("node:test");
const KubernetesLogClient = require("../build/dist/KubernetesLogClient").default;

test("streams pod logs with kubeconfig authentication and query options", async () => {
  let requestSeen;
  const newline = String.fromCharCode(10);
  const server = http.createServer((request, response) => {
    requestSeen = request;
    response.writeHead(200, { "content-type": "text/plain" });
    response.write("2026-12-03T10:00:00.000000000Z hello");
    setImmediate(() => response.end(newline));
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  const kubeConfig = {
    getCurrentCluster: () => ({ server: `http://127.0.0.1:${address.port}/` }),
    applyToHTTPSOptions: async (options) => {
      options.headers.Authorization = "Bearer test-service-account-token";
    },
  };
  const client = new KubernetesLogClient(kubeConfig);
  const output = new PassThrough();
  const chunks = [];
  output.on("data", (chunk) => chunks.push(chunk.toString()));

  try {
    const controller = await client.log(
      "payments",
      "api-123",
      "api",
      output,
      { follow: true, timestamps: true, sinceSeconds: 10 },
    );

    await once(output, "end");
    controller.abort();

    assert.equal(requestSeen.headers.authorization, "Bearer test-service-account-token");
    assert.match(requestSeen.url, /container=api/);
    assert.match(requestSeen.url, /follow=true/);
    assert.match(requestSeen.url, /timestamps=true/);
    assert.match(requestSeen.url, /sinceSeconds=10/);
    assert.equal(chunks.join(""), "2026-12-03T10:00:00.000000000Z hello" + newline);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});
