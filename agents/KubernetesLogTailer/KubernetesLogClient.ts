import * as http from "http";
import * as https from "https";
import * as k8s from "@kubernetes/client-node";

/*
 * Kubernetes log-follow requests are intentionally long-lived and can remain
 * silent for more than five minutes when a container has nothing to write.
 *
 * @kubernetes/client-node 2.x uses Undici fetch for Log.log(). Its default
 * response-body inactivity timeout is 300 seconds, which is inappropriate for
 * a quiet follow=true stream. Use Node's HTTP(S) client for this one endpoint:
 * KubeConfig.applyToHTTPSOptions() still supplies the service-account token,
 * custom CA/client certificates, TLS settings and configured proxy agent, but
 * Node does not impose an implicit response-body inactivity timeout.
 */

export interface KubernetesLogOptions {
  follow?: boolean;
  limitBytes?: number;
  pretty?: boolean;
  previous?: boolean;
  sinceSeconds?: number;
  sinceTime?: string;
  tailLines?: number;
  timestamps?: boolean;
}

export interface KubernetesLogWritable {
  destroyed: boolean;
  destroy(error?: Error): this;
}

export interface KubernetesLogClientLike {
  log(
    namespace: string,
    podName: string,
    containerName: string,
    stream: NodeJS.WritableStream & KubernetesLogWritable,
    options?: KubernetesLogOptions,
  ): Promise<AbortController>;
}

export default class KubernetesLogClient implements KubernetesLogClientLike {
  private readonly kubeConfig: k8s.KubeConfig;

  public constructor(kubeConfig: k8s.KubeConfig) {
    this.kubeConfig = kubeConfig;
  }

  public async log(
    namespace: string,
    podName: string,
    containerName: string,
    stream: NodeJS.WritableStream & KubernetesLogWritable,
    options?: KubernetesLogOptions,
  ): Promise<AbortController> {
    const cluster = this.kubeConfig.getCurrentCluster();
    if (!cluster) {
      throw new Error("No currently active Kubernetes cluster");
    }

    let baseUrl: string = cluster.server;
    while (baseUrl.endsWith("/")) {
      baseUrl = baseUrl.slice(0, -1);
    }
    const url: URL = new URL(
      `${baseUrl}/api/v1/namespaces/${encodeURIComponent(namespace)}/pods/${encodeURIComponent(podName)}/log`,
    );
    const params: URLSearchParams = url.searchParams;
    params.set("container", containerName);
    params.set("follow", String(options?.follow ?? false));
    params.set("pretty", String(options?.pretty ?? false));
    params.set("previous", String(options?.previous ?? false));
    params.set("timestamps", String(options?.timestamps ?? false));

    if (options?.limitBytes !== undefined) {
      params.set("limitBytes", String(options.limitBytes));
    }
    if (options?.sinceSeconds !== undefined) {
      if (options.sinceTime !== undefined) {
        throw new Error("at most one of sinceTime or sinceSeconds may be specified");
      }
      params.set("sinceSeconds", String(options.sinceSeconds));
    }
    if (options?.sinceTime !== undefined) {
      params.set("sinceTime", options.sinceTime);
    }
    if (options?.tailLines !== undefined) {
      params.set("tailLines", String(options.tailLines));
    }

    const requestOptions: https.RequestOptions = {
      method: "GET",
      headers: { Accept: "text/plain" },
    };
    await this.kubeConfig.applyToHTTPSOptions(requestOptions);

    const controller: AbortController = new AbortController();
    let request: http.ClientRequest | null = null;
    let responseStarted: boolean = false;

    const abortRequest = (): void => {
      if (request && !request.destroyed) {
        // No error argument: an intentional stop must not trigger a reconnect.
        request.destroy();
      }
    };
    controller.signal.addEventListener("abort", abortRequest, { once: true });

    await new Promise<void>((resolve, reject): void => {
      const fail = (error: Error): void => {
        if (controller.signal.aborted) {
          return;
        }
        if (!responseStarted) {
          reject(error);
        } else if (!stream.destroyed) {
          stream.destroy(error);
        }
      };

      const onResponse = (response: http.IncomingMessage): void => {
        if (response.statusCode !== 200) {
          let responseBody: string = "";
          response.setEncoding("utf8");
          response.on("data", (chunk: string): void => {
            if (responseBody.length < 8192) {
              responseBody += chunk.slice(0, 8192 - responseBody.length);
            }
          });
          response.on("error", (error: Error): void => {
            fail(error);
          });
          response.on("end", (): void => {
            fail(
              new Error(
                `Kubernetes log request failed: HTTP ${response.statusCode ?? "unknown"} ${responseBody}`.trim(),
              ),
            );
          });
          return;
        }

        responseStarted = true;
        response.on("error", (error: Error): void => {
          fail(error);
        });
        response.on("aborted", (): void => {
          fail(new Error("Kubernetes log response was aborted"));
        });
        response.on("close", (): void => {
          if (!response.complete && !controller.signal.aborted) {
            fail(new Error("Kubernetes log response closed before completion"));
          }
        });
        response.pipe(stream);
        resolve();
      };

      request =
        url.protocol === "http:"
          ? http.request(url, requestOptions, onResponse)
          : https.request(url, requestOptions, onResponse);

      request.on("error", (error: Error): void => {
        fail(error);
      });
      request.end();
    }).catch((error: unknown): never => {
      controller.signal.removeEventListener("abort", abortRequest);
      throw error;
    });

    return controller;
  }
}
