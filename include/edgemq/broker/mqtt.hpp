#pragma once

#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/clock.hpp"
#include "edgemq/net/buffer.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

namespace edgemq {

// MQTT 控制报文类型，编号即固定头高 4 位。
enum class PacketType : std::uint8_t {
    Connect = 1,
    ConnAck = 2,
    Publish = 3,
    PubAck = 4,
    PubRec = 5,
    PubRel = 6,
    PubComp = 7,
    Subscribe = 8,
    SubAck = 9,
    Unsubscribe = 10,
    UnsubAck = 11,
    PingReq = 12,
    PingResp = 13,
    Disconnect = 14,
};

// CONNACK 返回码
enum class ConnackCode : std::uint8_t {
    Accepted = 0,
    BadProtocolVersion = 1,
    IdentifierRejected = 2,
    ServerUnavailable = 3,
    BadCredentials = 4,
    NotAuthorized = 5,
};

inline constexpr std::uint8_t SubscribeFlags = 0x02;
inline constexpr std::uint8_t UnsubscribeFlags = 0x02;
inline constexpr std::uint8_t SubackFailure = 0x80;

// ==== CONNECT ====
// 解码后的 CONNECT 视图：指向本次输入缓冲，仅本次处理有效。
struct ConnectView {
    std::string_view client_id;
    std::string_view will_topic;
    std::span<const std::uint8_t> will_payload;
    std::string_view username;
    std::span<const std::uint8_t> password;

    std::uint8_t proto_level{};
    bool clean_session{};
    bool has_will{};
    QoS will_qos{};
    bool will_retain{};
    bool has_username{};
    bool has_password{};
    std::uint16_t keep_alive{};
};

// ==== PUBLISH ====
// 非拥有型视图：供解码、转发和编码共用，不复制主题与负载。
struct PublishView {
    std::string_view topic;
    std::span<const std::uint8_t> payload;
    QoS qos{};
    bool retain{};
    bool dup{};
    std::uint16_t packet_id{}; // qos > 0 时有效
};

// MQTT UTF-8 字符串校验：格式合法、不含 NUL/代理项/超长编码。
[[nodiscard]] bool mqtt_utf8_valid(std::string_view text) noexcept;

[[nodiscard]] std::optional<ConnectView> mqtt_decode_connect(std::span<const std::uint8_t> body);
[[nodiscard]] std::optional<PublishView> mqtt_decode_publish(std::span<const std::uint8_t> body,
                                                             std::uint8_t flags);

// 编码并发送一条 PUBLISH；调用方负责 packet id 分配与 inflight 登记。
// 返回 0 成功（已入发送缓冲），-1 失败
int mqtt_send_publish(TcpConnection *c, const PublishView &message);

// 扫描所有会话，重发超时未确认的 QoS1/QoS2 消息并补发离线队列
void mqtt_retransmit_all(edgemq::TimePoint now);

// 连接异常关闭时发布 Will 消息（正常 DISCONNECT 会先清除 Will）
void mqtt_publish_will(TcpConnection *c);

// 读锁下遇到需要写锁的报文时返回此值，保留该报文，待重新验证 Channel 后处理。
inline constexpr int NeedsExclusive = 1;
int mqtt_process(TcpConnection *c, bool shared = false);

} // namespace edgemq
