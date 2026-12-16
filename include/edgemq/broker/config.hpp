#pragma once

#include <chrono>
#include <cstddef>

namespace edgemq {

struct BrokerConfig {
    int io_threads{0};
    bool trace_packets{false};
    int max_sessions{1024}; // 持久会话上限，0 表示不限制
    int max_retained{4096}; // retained 消息上限，0 表示不限制
    int max_subscriptions{256}; // 每会话订阅上限，0 表示不限制
    std::size_t max_read_buffer{1024u * 1024u};
    std::size_t max_write_buffer{2u * 1024u * 1024u};
    std::chrono::milliseconds qos_retry{2000};
    std::chrono::milliseconds inflight_timeout{60000}; // 0 = 不限制
    int max_inflight_retries{0}; // 0 = 不限制
    std::chrono::milliseconds session_expiry{86400000}; // 0 = 不限制
    std::chrono::milliseconds stats_interval{0}; // 0 = 关闭

    // 可选用户名/密码认证；username 为 nullptr 表示关闭认证
    const char *auth_username{nullptr};
    const char *auth_password{nullptr};

    // TLS；两个都为空表示明文，任一为空表示配置错误
    const char *tls_cert{nullptr};
    const char *tls_key{nullptr};

    // ACL 文件；nullptr/空表示不启用授权
    const char *acl_file{nullptr};
};

extern BrokerConfig g_config;

void config_defaults();

} // namespace edgemq
