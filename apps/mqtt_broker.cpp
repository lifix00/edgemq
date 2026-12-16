#include "edgemq/broker/server.hpp"
#include "edgemq/broker/acl.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection.hpp"
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>

#define LISTEN_PORT 1883

static int parse_long_option(const char *name, const char *value, long min,
                             long max, long *out) {
    char *end = nullptr;
    errno = 0;
    long v = strtol(value, &end, 10);
    if (errno != 0 || end == value || *end != '\0' || v < min || v > max) {
        fprintf(stderr, "invalid %s: %s\n", name, value);
        return -1;
    }
    *out = v;
    return 0;
}

static void print_usage(const char *prog) {
    fprintf(stderr,
            "usage: %s [options]\n"
            "  --port PORT\n"
            "  --state-file PATH\n"
            "  --max-sessions N       持久会话上限，0 = 不限制\n"
            "  --max-retained N       retained 上限，0 = 不限制\n"
            "  --max-subscriptions N  每会话订阅上限，0 = 不限制\n"
            "  --max-read-buffer N    读缓冲上限（字节）\n"
            "  --max-write-buffer N   写缓冲上限（字节）\n"
            "  --qos-retry-ms N       QoS1/QoS2 重传间隔\n"
            "  --inflight-timeout-ms N 发送后未确认的超时，0 = 不限制\n"
            "  --max-inflight-retries N 最大重传次数，0 = 不限制\n"
            "  --session-expiry-ms N  离线持久会话存活时间，0 = 不限制\n"
            "  --stats-interval-ms N  定期打印统计，0 = 关闭\n"
            "  --trace-packets        打印逐包处理日志（默认关闭）\n"
            "  --username USER        启用用户名认证\n"
            "  --password PASS        启用密码认证（需同时提供 --username）\n"
            "  --io-threads N         I/O workers (0-32, default 0)\n"
            "  --tls-cert PATH        TLS 证书链（PEM）\n"
            "  --tls-key PATH         TLS 私钥（PEM，需与证书匹配）\n"
            "  --acl-file PATH        启用 topic 授权（ACL 文件）\n",
            prog);
}

int main(int argc, char *argv[]) try {
    int port = LISTEN_PORT;
    const char *state_path = "mqtt-broker.state";
    config_defaults();

    for (int i = 1; i < argc; i++) {
        long v;
        if (strcmp(argv[i], "--port") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "--port requires a value\n");
                return 1;
            }
            port = atoi(argv[++i]);
            if (port <= 0 || port > 65535) {
                fprintf(stderr, "invalid port: %d\n", port);
                return 1;
            }
        } else if (strcmp(argv[i], "--trace-packets") == 0) {
            g_config.trace_packets = true;
        } else if (strcmp(argv[i], "--io-threads") == 0) {
            if (i + 1 >= argc || parse_long_option("--io-threads", argv[++i], 0, 32, &v) < 0)
                return 1;
            g_config.io_threads = static_cast<int>(v);
        } else if (strcmp(argv[i], "--state-file") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "--state-file requires a value\n");
                return 1;
            }
            state_path = argv[++i];
        } else if (strcmp(argv[i], "--max-sessions") == 0) {
            if (i + 1 >= argc ||
                parse_long_option("--max-sessions", argv[++i], 0, 1000000,
                                  &v) < 0)
                return 1;
            g_config.max_sessions = (int)v;
        } else if (strcmp(argv[i], "--max-retained") == 0) {
            if (i + 1 >= argc ||
                parse_long_option("--max-retained", argv[++i], 0, 1000000,
                                  &v) < 0)
                return 1;
            g_config.max_retained = (int)v;
        } else if (strcmp(argv[i], "--max-subscriptions") == 0) {
            if (i + 1 >= argc ||
                parse_long_option("--max-subscriptions", argv[++i], 0,
                                  1000000, &v) < 0)
                return 1;
            g_config.max_subscriptions = (int)v;
        } else if (strcmp(argv[i], "--max-read-buffer") == 0) {
            if (i + 1 >= argc ||
                parse_long_option("--max-read-buffer", argv[++i], 4096,
                                  64 * 1024 * 1024, &v) < 0)
                return 1;
            g_config.max_read_buffer = (size_t)v;
        } else if (strcmp(argv[i], "--max-write-buffer") == 0) {
            if (i + 1 >= argc ||
                parse_long_option("--max-write-buffer", argv[++i], 4096,
                                  64 * 1024 * 1024, &v) < 0)
                return 1;
            g_config.max_write_buffer = (size_t)v;
        } else if (strcmp(argv[i], "--qos-retry-ms") == 0) {
            if (i + 1 >= argc ||
                parse_long_option("--qos-retry-ms", argv[++i], 100, 600000,
                                  &v) < 0)
                return 1;
            g_config.qos_retry_ms = (int)v;
        } else if (strcmp(argv[i], "--inflight-timeout-ms") == 0) {
            if (i + 1 >= argc ||
                parse_long_option("--inflight-timeout-ms", argv[++i], 0,
                                  86400000, &v) < 0)
                return 1;
            g_config.inflight_timeout_ms = (int)v;
        } else if (strcmp(argv[i], "--max-inflight-retries") == 0) {
            if (i + 1 >= argc ||
                parse_long_option("--max-inflight-retries", argv[++i], 0,
                                  1000000, &v) < 0)
                return 1;
            g_config.max_inflight_retries = (int)v;
        } else if (strcmp(argv[i], "--session-expiry-ms") == 0) {
            if (i + 1 >= argc ||
                parse_long_option("--session-expiry-ms", argv[++i], 0,
                                  604800000, &v) < 0)
                return 1;
            g_config.session_expiry_ms = (int)v;
        } else if (strcmp(argv[i], "--stats-interval-ms") == 0) {
            if (i + 1 >= argc ||
                parse_long_option("--stats-interval-ms", argv[++i], 0,
                                  3600000, &v) < 0)
                return 1;
            g_config.stats_interval_ms = (int)v;
        } else if (strcmp(argv[i], "--username") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "--username requires a value\n");
                return 1;
            }
            g_config.auth_username = argv[++i];
        } else if (strcmp(argv[i], "--password") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "--password requires a value\n");
                return 1;
            }
            g_config.auth_password = argv[++i];
        } else if (strcmp(argv[i], "--tls-cert") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "--tls-cert requires a value\n");
                return 1;
            }
            g_config.tls_cert = argv[++i];
        } else if (strcmp(argv[i], "--tls-key") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "--tls-key requires a value\n");
                return 1;
            }
            g_config.tls_key = argv[++i];
        } else if (strcmp(argv[i], "--acl-file") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "--acl-file requires a value\n");
                return 1;
            }
            g_config.acl_file = argv[++i];
        } else {
            print_usage(argv[0]);
            return 1;
        }
    }

    if (g_config.auth_password && !g_config.auth_username) {
        fprintf(stderr, "--password requires --username\n");
        return 1;
    }
    if (g_config.auth_username &&
        strlen(g_config.auth_username) >= MAX_USERNAME_LEN) {
        fprintf(stderr, "--username too long\n");
        return 1;
    }
    if ((g_config.tls_cert && !g_config.tls_key) ||
        (!g_config.tls_cert && g_config.tls_key)) {
        fprintf(stderr, "--tls-cert and --tls-key must be provided together\n");
        return 1;
    }
    if (connection_tls_init(g_config.tls_cert, g_config.tls_key) < 0)
        return 1;
    if (g_config.acl_file && !g_config.auth_username) {
        fprintf(stderr, "warning: ACL enabled without authentication; "
                        "all clients are 'anonymous'\n");
    }
    if (acl_init(g_config.acl_file) < 0)
        return 1;

    return edgemq::BrokerServer{}.run(port, state_path);
} catch (const std::exception& error) {
    fprintf(stderr, "%s\n", error.what());
    return 1;
}
