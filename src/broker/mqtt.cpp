#include "edgemq/broker/mqtt.hpp"
#include "edgemq/broker/acl.hpp"
#include "edgemq/broker/codec.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/subscription.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <iterator>
#include <optional>
#include <span>
#include <string_view>

namespace edgemq {

// MQTT UTF-8 字符串：格式合法，且 MQTT 3.1.1 禁止 U+0000（[MQTT-1.5.3-2]）。
bool mqtt_utf8_valid(std::string_view text) noexcept {
    std::size_t i = 0;
    while (i < text.size()) {
        const auto lead = static_cast<unsigned char>(text[i]);
        if (lead == 0x00)
            return false;
        if (lead < 0x80) {
            ++i;
            continue;
        }

        std::size_t len = 0;
        std::uint32_t cp = 0;
        if ((lead & 0xE0) == 0xC0) {
            len = 2;
            cp = lead & 0x1F;
        } else if ((lead & 0xF0) == 0xE0) {
            len = 3;
            cp = lead & 0x0F;
        } else if ((lead & 0xF8) == 0xF0) {
            len = 4;
            cp = lead & 0x07;
        } else {
            return false;
        }
        if (i + len > text.size())
            return false;
        for (std::size_t k = 1; k < len; ++k) {
            const auto cont = static_cast<unsigned char>(text[i + k]);
            if ((cont & 0xC0) != 0x80)
                return false;
            cp = (cp << 6) | (cont & 0x3F);
        }
        // 拒绝超长编码、UTF-16 代理区以及超出 Unicode 范围的值。
        if ((len == 2 && cp < 0x80) || (len == 3 && cp < 0x800) || (len == 4 && cp < 0x10000) ||
            cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF))
            return false;
        i += len;
    }
    return true;
}

namespace {

// ============ 工具：报文内字符串读取 ============
// MQTT 字符串/二进制字段格式：2 字节长度（大端） + 内容。
bool takeString(std::span<const std::uint8_t> &body, std::string_view &out) {
    if (body.size() < 2)
        return false;
    const std::size_t len = (static_cast<std::size_t>(body[0]) << 8) | body[1];
    if (body.size() - 2 < len)
        return false;
    const std::string_view value{reinterpret_cast<const char *>(body.data() + 2), len};
    if (!mqtt_utf8_valid(value))
        return false;
    out = value;
    body = body.subspan(2 + len);
    return true;
}

bool takeBinary(std::span<const std::uint8_t> &body, std::span<const std::uint8_t> &out) {
    if (body.size() < 2)
        return false;
    const std::size_t len = (static_cast<std::size_t>(body[0]) << 8) | body[1];
    if (body.size() - 2 < len)
        return false;
    out = body.subspan(2, len);
    body = body.subspan(2 + len);
    return true;
}

bool takeU16(std::span<const std::uint8_t> &body, std::uint16_t &out) {
    if (body.size() < 2)
        return false;
    out = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    body = body.subspan(2);
    return true;
}

constexpr std::uint8_t publishFlags(QoS qos, bool dup, bool retain) {
    return static_cast<std::uint8_t>(((dup ? 1u : 0u) << 3) | (wireValue(qos) << 1) |
                                     (retain ? 1u : 0u));
}

} // namespace

// ============ CONNECT 解码 ============
std::optional<ConnectView> mqtt_decode_connect(std::span<const std::uint8_t> body) {
    ConnectView out;
    std::string_view proto_name;
    if (!takeString(body, proto_name) || proto_name != "MQTT")
        return std::nullopt;

    std::uint8_t proto_level = 0;
    std::uint8_t connect_flags = 0;
    if (body.size() < 2)
        return std::nullopt;
    proto_level = body[0];
    connect_flags = body[1];
    body = body.subspan(2);
    out.proto_level = proto_level;

    // 检验：bit 0 必须为 0（保留位，MQTT 3.1.1 规范要求）
    if (connect_flags & 0x01)
        return std::nullopt;
    out.clean_session = (connect_flags >> 1) & 0x01;
    const bool has_will = (connect_flags >> 2) & 0x01;
    const std::uint8_t will_qos = (connect_flags >> 3) & 0x03;
    const bool will_retain = (connect_flags >> 5) & 0x01;
    out.has_username = (connect_flags >> 7) & 0x01;
    out.has_password = (connect_flags >> 6) & 0x01;

    // 没有 Will 时 Will QoS / Will Retain 必须为 0
    if (!has_will && (will_qos != 0 || will_retain))
        return std::nullopt;
    if (will_qos == 3)
        return std::nullopt; // 保留值，非法
    if (out.has_password && !out.has_username)
        return std::nullopt; // MQTT 3.1.1：没有用户名时不能有密码

    out.has_will = has_will;
    out.will_qos = qosFromWire(will_qos);
    out.will_retain = will_retain;

    if (!takeU16(body, out.keep_alive))
        return std::nullopt;

    if (!takeString(body, out.client_id))
        return std::nullopt;

    if (out.has_will) {
        if (!takeString(body, out.will_topic) || !takeBinary(body, out.will_payload))
            return std::nullopt;
    }
    if (out.has_username && !takeString(body, out.username))
        return std::nullopt;
    if (out.has_password && !takeBinary(body, out.password))
        return std::nullopt;

    // MQTT 3.1.1：CONNECT 载荷必须恰好被上述字段消费完，不能有尾部数据。
    if (!body.empty())
        return std::nullopt;

    return out;
}

// ======== PUBLISH 解码 ========
std::optional<PublishView> mqtt_decode_publish(std::span<const std::uint8_t> body,
                                               std::uint8_t flags) {
    PublishView out;
    out.dup = (flags >> 3) & 0x01;
    const std::uint8_t qos = (flags >> 1) & 0x03;
    out.retain = flags & 0x01;

    // 检查标志
    if (!validQoS(qos))
        return std::nullopt;
    if (qos == 0 && out.dup)
        return std::nullopt; // QoS0 不能带 DUP
    out.qos = qosFromWire(qos);

    if (!takeString(body, out.topic))
        return std::nullopt;
    if (out.topic.empty())
        return std::nullopt;
    if (out.topic.find('+') != std::string_view::npos ||
        out.topic.find('#') != std::string_view::npos)
        return std::nullopt; // topic 不能有通配符

    if (qos > 0) {
        if (!takeU16(body, out.packet_id) || out.packet_id == 0)
            return std::nullopt;
    }
    out.payload = body;
    return out;
}

namespace {
// 同一批输入中每个目标只入链一次。跨线程目标仍由其 owner 处理可写事件。
class OutputBatch {
    inline static thread_local OutputBatch *active_{};
    OutputBatch *previous_ = active_;
    TcpConnection *head_{};
    // Consecutive QoS 0 frames for a foreign channel use one mailbox append.
    // Reserve the budget per frame, including bytes still staged on this stack.
    TcpConnection *remote_{};
    size_t used_{};
    std::uint8_t bytes_[4096];

    void postRemote() {
        if (!remote_)
            return;
        if (!remote_->channel.owner->postReserved(*remote_, {bytes_, used_}))
            connection_mark_dead(remote_); // allocation failed after accepting the batch
        remote_ = nullptr;
        used_ = 0;
    }

  public:
    OutputBatch() { active_ = this; }
    OutputBatch(const OutputBatch &) = delete;
    ~OutputBatch() {
        active_ = previous_;
        postRemote();
        while (head_) {
            auto *c = head_;
            head_ = c->next_flush;
            c->next_flush = nullptr;
            c->flush_pending = false;
            if (!c->dead && c->output.size() && c->flush() < 0)
                connection_mark_dead(c);
        }
    }

    static std::uint8_t *stage(TcpConnection *c, size_t n, std::uint8_t qos) {
        auto *batch = active_;
        if (!batch)
            return nullptr;
        // QoS 1/2 must enter the mailbox while the session lock is held.
        if (batch->remote_ != c || qos || n > sizeof(batch->bytes_) - batch->used_)
            batch->postRemote();
        if (qos || n > sizeof(batch->bytes_))
            return nullptr;
        if (!c->charge(n)) {
            // Post older bytes before retrying the normal, immediate path.
            batch->postRemote();
            return nullptr;
        }
        batch->remote_ = c;
        auto *dst = batch->bytes_ + batch->used_;
        batch->used_ += n;
        return dst;
    }

    static int schedule(TcpConnection *c) {
        if (!active_)
            return c->flush();
        if (!c->flush_pending) {
            c->flush_pending = true;
            c->next_flush = active_->head_;
            active_->head_ = c;
        }
        return 0;
    }
};

// ======== 编码/控制报文辅助 ========
int sendConnack(TcpConnection *c, bool session_present, ConnackCode return_code) {
    std::uint8_t pkt[4];
    pkt[0] = 0x20; // type=CONNACK, flags=0
    pkt[1] = 0x02; // remaining_length = 2
    pkt[2] = session_present ? 1 : 0;
    pkt[3] = static_cast<std::uint8_t>(return_code);
    return c->send(pkt, sizeof(pkt));
}

// ==== PUBLISH 编码 ====
int sendPublishPacket(TcpConnection *c, const PublishView &message) {
    const std::uint8_t flags = publishFlags(message.qos, message.dup, message.retain);
    const std::size_t topic_len = message.topic.size();
    const std::size_t payload_len = message.payload.size();
    if (topic_len > UINT16_MAX || payload_len > codec::maxRemainingLength)
        return -1;
    const std::size_t remaining =
        2 + topic_len + (message.qos != QoS::AtMostOnce ? 2 : 0) + payload_len;
    const auto header = codec::encode(
        static_cast<std::uint8_t>((static_cast<std::uint8_t>(PacketType::Publish) << 4) | flags),
        remaining);
    if (!header)
        return -1;

    const std::size_t total = header->size + remaining;
    const bool remote = c->foreign();
    auto *dst = remote ? OutputBatch::stage(c, total, wireValue(message.qos)) : nullptr;
    if (remote && !dst) {
        const std::uint8_t length[]{static_cast<std::uint8_t>(topic_len >> 8),
                                    static_cast<std::uint8_t>(topic_len)};
        const std::uint8_t id[]{static_cast<std::uint8_t>(message.packet_id >> 8),
                                static_cast<std::uint8_t>(message.packet_id)};
        return c->channel.owner->post(
                   *c, {{header->bytes.data(), header->size},
                        length,
                        {reinterpret_cast<const std::uint8_t *>(message.topic.data()), topic_len},
                        {id, message.qos != QoS::AtMostOnce ? 2u : 0u},
                        message.payload})
                   ? 0
                   : -1;
    }

    // 整包预留，避免缓冲不足时留下半条 PUBLISH。
    if (!remote) {
        if (!c->reserveOutput(total))
            return -1;
        dst = reinterpret_cast<std::uint8_t *>(c->output.tail());
    }
    memcpy(dst, header->bytes.data(), header->size);
    dst += header->size;
    *dst++ = static_cast<std::uint8_t>(topic_len >> 8);
    *dst++ = static_cast<std::uint8_t>(topic_len);
    memcpy(dst, message.topic.data(), topic_len);
    dst += topic_len;
    if (message.qos != QoS::AtMostOnce) {
        *dst++ = static_cast<std::uint8_t>(message.packet_id >> 8);
        *dst++ = static_cast<std::uint8_t>(message.packet_id);
    }
    if (payload_len)
        memcpy(dst, message.payload.data(), payload_len);
    if (remote)
        return 0;
    c->output.commit(total);
    return OutputBatch::schedule(c);
}

// QoS 1/2 的四字节确认报文与下行 PUBLISH 共用同一条有序发送队列。
int sendPidAck(TcpConnection *c, std::uint8_t first_byte, std::uint16_t packet_id) {
    if (c->foreign()) {
        const std::uint8_t ack[]{first_byte, 2, static_cast<std::uint8_t>(packet_id >> 8),
                                 static_cast<std::uint8_t>(packet_id)};
        return c->channel.owner->post(*c, {ack}) ? 0 : -1;
    }
    if (!c->reserveOutput(4))
        return -1;
    auto *dst = reinterpret_cast<std::uint8_t *>(c->output.tail());
    dst[0] = first_byte;
    dst[1] = 2;
    dst[2] = static_cast<std::uint8_t>(packet_id >> 8);
    dst[3] = static_cast<std::uint8_t>(packet_id);
    c->output.commit(4);
    return OutputBatch::schedule(c);
}

int sendPubrec(TcpConnection *c, std::uint16_t packet_id) {
    return sendPidAck(c, 0x50, packet_id);
}
int sendPubrel(TcpConnection *c, std::uint16_t packet_id) {
    return sendPidAck(c, 0x62, packet_id);
}
int sendPubcomp(TcpConnection *c, std::uint16_t packet_id) {
    return sendPidAck(c, 0x70, packet_id);
}

// 统一入口：先处理 retained 存储，再向现有订阅者实时转发。
// 实时转发的 RETAIN 必须为 0；retained 消息只在新订阅时以 RETAIN=1 投递。
void brokerPublish(std::string_view topic, std::span<const std::uint8_t> payload, QoS qos,
                   bool retain) {
    if (retain) {
        if (retained_store(topic, payload, qos) < 0) {
            fprintf(stderr, "failed to store retained message for '%.*s'\n",
                    static_cast<int>(topic.size()), topic.data());
        }
    }
    // 没有订阅者时不需要走 trie；QoS0 消息直接丢弃，QoS1/2 仍由调用方回 ACK。
    if (subscription_count() == 0)
        return;
    subscription_deliver(topic, payload, qos, false);
}

std::uint32_t g_auto_client_seq = 0;

// 把会话离线队列里的消息搬进 inflight 并发送
void sessionFlushQueue(Session *s, TcpConnection *c) {
    while (!s->offline_queue.empty()) {
        if (s->inflight.size() >= MaxInflight)
            break;

        const QueuedMessage &q = s->offline_queue.front();
        const std::uint16_t packet_id = session_alloc_packet_id(s);
        if (packet_id == 0)
            break;

        InflightEntry *e = session_inflight_add(s, packet_id, q.qos, q.retain, q.topic, q.payload);
        if (!e)
            break;

        // 先完成队列到 inflight 的状态转换，再从网络发送。
        s->offline_queue.pop_front();

        if (sendPublishPacket(c, {e->topic, e->payload, e->qos, e->retain, false, e->packet_id}) <
            0)
            break; // 保留 inflight，后续重传
    }
}

// 持久会话重连：先原 packet id + DUP=1 重发未确认消息，再补发离线队列
void sessionResume(Session *s, TcpConnection *c) {
    const auto now = edgemq::SteadyClock::now();
    for (auto &e : s->inflight) {
        // 新连接上重新开始计算 ACK 超时和重试次数；
        // 离线期间不把旧连接上的等待时间算到新连接头上。
        e.first_sent = now;
        e.retry_count = 0;

        if (e.qos == QoS::ExactlyOnce && e.state == InflightState::WaitPubComp) {
            // 已经进入 PUBREL 阶段，重连后重发 PUBREL
            if (sendPubrel(c, e.packet_id) == 0)
                e.last_sent = now;
        } else if (sendPublishPacket(c, {e.topic, e.payload, e.qos, e.retain, true, e.packet_id}) ==
                   0) {
            // QoS1 或 QoS2 的 PUBLISH 阶段：DUP=1 重发
            e.last_sent = now;
        }
    }

    // 入站 QoS2：已经回过 PUBREC 但还没等到 PUBREL 的消息，重连后补发 PUBREC
    for (const auto &entry : s->incoming_qos2)
        sendPubrec(c, entry.packet_id);

    sessionFlushQueue(s, c);
}

// 把 CONNECT 中的 Will 复制到连接；失败返回 -1
int connectionStoreWill(TcpConnection *c, const ConnectView &mc) {
    if (!mc.has_will)
        return 0;

    if (mc.will_topic.empty() || mc.will_topic.find('+') != std::string_view::npos ||
        mc.will_topic.find('#') != std::string_view::npos) {
        fprintf(stderr, "fd=%d invalid Will topic\n", c->fd());
        return -1;
    }

    try {
        c->will = {};
        c->will.topic.assign(mc.will_topic.data(), mc.will_topic.size());
        if (!mc.will_payload.empty())
            c->will.payload.assign(mc.will_payload.begin(), mc.will_payload.end());
    } catch (const std::bad_alloc &) {
        return -1;
    }
    c->will.qos = mc.will_qos;
    c->will.retain = mc.will_retain;
    return 0;
}

// 返回: 0 继续, -1 关闭连接
int handleConnect(TcpConnection *c, std::span<const std::uint8_t> body) {
    // 状态检查：必须处于 CONNECTING
    if (c->state != ConnectionState::Connecting) {
        fprintf(stderr, "fd=%d protocol violation: CONNECT after CONNECT\n", c->fd());
        return -1;
    }

    const auto decoded = mqtt_decode_connect(body);
    if (!decoded) {
        fprintf(stderr, "fd=%d malformed CONNECT\n", c->fd());
        return -1;
    }
    const ConnectView &mc = *decoded;

    // 协议级别校验
    if (mc.proto_level != 4) {
        fprintf(stderr, "fd=%d unsupported protocol level %u\n", c->fd(), mc.proto_level);
        sendConnack(c, false, ConnackCode::BadProtocolVersion);
        connection_request_close(c);
        return -1; // 发完就关
    }

    // 用户名密码认证（可选）
    if (g_config.auth_username) {
        const std::string_view expected_user{g_config.auth_username};
        bool ok = mc.has_username && mc.username == expected_user;

        if (ok && g_config.auth_password) {
            const std::string_view expected_pass{g_config.auth_password};
            ok = mc.has_password && mc.password.size() == expected_pass.size() &&
                 std::equal(mc.password.begin(), mc.password.end(),
                            reinterpret_cast<const std::uint8_t *>(expected_pass.data()));
        }

        if (!ok) {
            fprintf(stderr, "fd=%d authentication failed\n", c->fd());
            sendConnack(c, false, ConnackCode::BadCredentials);
            connection_request_close(c);
            return -1;
        }
    }

    // 授权身份：启用认证时用配置的用户；未启用认证时一律视为 anonymous，
    // 不信任 CONNECT 里客户端自报的 username，避免 ACL 被冒充。
    const char *identity = g_config.auth_username ? g_config.auth_username : "anonymous";
    snprintf(c->username, sizeof(c->username), "%s", identity);

    // Will 本质上是发布，CONNECT 阶段先做写权限检查。
    if (mc.has_will && !acl_check_publish(c->username, mc.will_topic)) {
        fprintf(stderr, "fd=%d Will topic denied\n", c->fd());
        sendConnack(c, false, ConnackCode::NotAuthorized);
        connection_request_close(c);
        return -1;
    }

    // Client ID 校验
    if (mc.client_id.empty() && !mc.clean_session) {
        fprintf(stderr, "fd=%d empty client id with clean_session=0\n", c->fd());
        sendConnack(c, false, ConnackCode::IdentifierRejected);
        connection_request_close(c);
        return -1;
    }

    if (mc.client_id.size() >= MaxClientIdLen) {
        fprintf(stderr, "fd=%d client id too long (%zu bytes)\n", c->fd(), mc.client_id.size());
        sendConnack(c, false, ConnackCode::IdentifierRejected);
        connection_request_close(c);
        return -1;
    }

    if (connectionStoreWill(c, mc) < 0)
        return -1;
    c->keep_alive = mc.keep_alive;

    char client_id[MaxClientIdLen];
    if (mc.client_id.empty()) {
        // 空 client id + clean_session=1：由 broker 生成唯一 id，避免会话冲突
        snprintf(client_id, sizeof(client_id), "$auto-%u", ++g_auto_client_seq);
    } else {
        memcpy(client_id, mc.client_id.data(), mc.client_id.size());
        client_id[mc.client_id.size()] = '\0';
    }

    Session *s = session_find(client_id);
    bool session_present = false;

    if (s) {
        // 同一个 client id 的旧连接必须断开（会话状态保留给新连接）
        if (s->conn) {
            TcpConnection *old = s->conn;
            s->conn = nullptr;
            old->session = nullptr;
            printf("fd=%d takeover client_id='%s' from fd=%d\n", c->fd(), client_id, old->fd());
            connection_mark_dead(old);
        }

        // clean session 的状态不可恢复：新连接带 clean=1，或旧会话本身是 clean
        if (s->clean_session || mc.clean_session) {
            session_destroy(s);
            s = nullptr;
        } else {
            session_present = true;
        }
    }

    if (!s) {
        s = session_create(client_id, mc.clean_session, mc.keep_alive);
        if (!s) {
            fprintf(stderr, "fd=%d out of memory for session\n", c->fd());
            sendConnack(c, false, ConnackCode::ServerUnavailable);
            connection_request_close(c);
            return -1;
        }
    } else {
        s->keep_alive = mc.keep_alive;
        s->clean_session = mc.clean_session;
    }

    session_attach(s, c);

    printf("fd=%d CONNECT: client_id='%s', clean=%u, keepalive=%u, proto=%u, "
           "session_present=%u\n",
           c->fd(), s->client_id, mc.clean_session ? 1u : 0u, mc.keep_alive, mc.proto_level,
           session_present ? 1u : 0u);

    // 发送 CONNACK 接受
    if (sendConnack(c, session_present, ConnackCode::Accepted) < 0)
        return -1;

    if (session_present)
        sessionResume(s, c);

    return 0;
}

// ======= handle PUBLISH ========
int handlePublish(TcpConnection *c, std::span<const std::uint8_t> body, std::uint8_t flags) {
    const auto decoded = mqtt_decode_publish(body, flags);
    if (!decoded) {
        fprintf(stderr, "fd=%d malformed PUBLISH\n", c->fd());
        return -1;
    }
    const PublishView &p = *decoded;

    if (acl_enabled() && !acl_check_publish(c->username, p.topic)) {
        fprintf(stderr, "fd=%d PUBLISH denied topic='%.*s'\n", c->fd(),
                static_cast<int>(p.topic.size()), p.topic.data());
        return -1;
    }

    metrics_message_received();
    if (g_config.trace_packets)
        printf("fd=%d PUBLISH topic='%.*s' payload=%zu bytes qos=%u retain=%u\n", c->fd(),
               static_cast<int>(p.topic.size()), p.topic.data(), p.payload.size(), wireValue(p.qos),
               p.retain ? 1u : 0u);

    Session *sess = c->session;
    if (!sess)
        return -1;

    // QoS2 第一阶段：保存消息，回 PUBREC，等 PUBREL 后再投递
    if (p.qos == QoS::ExactlyOnce) {
        if (session_incoming_qos2_find(sess, p.packet_id)) {
            // 重复 PUBLISH：消息已在等 PUBREL，只重发 PUBREC
            if (g_config.trace_packets)
                printf("fd=%d duplicate QoS2 PUBLISH mid=%u, resend PUBREC\n", c->fd(),
                       p.packet_id);
            return sendPubrec(c, p.packet_id) < 0 ? -1 : 0;
        }

        if (!session_incoming_qos2_add(sess, p.packet_id, p.retain, p.topic, p.payload)) {
            fprintf(stderr, "fd=%d incoming QoS2 table full\n", c->fd());
            return -1;
        }

        if (sendPubrec(c, p.packet_id) < 0)
            return -1;
        if (g_config.trace_packets)
            printf("fd=%d PUBREC queued for mid=%u (wait PUBREL)\n", c->fd(), p.packet_id);
        return 0;
    }

    // QoS0 或 QoS1：先完成 retained 存储 / 离线入队 / 转发，
    // 再将 PUBACK 入队。快照由 persistence_tick 异步合并写出。
    brokerPublish(p.topic, p.payload, p.qos, p.retain);

    if (p.qos == QoS::AtLeastOnce) {
        if (sendPidAck(c, 0x40, p.packet_id) < 0)
            return -1;
        if (g_config.trace_packets)
            printf("fd=%d PUBACK queued for mid=%u\n", c->fd(), p.packet_id);
    }

    if (g_config.trace_packets)
        printf("fd=%d PUBLISH handled (retain=%u)\n", c->fd(), p.retain ? 1u : 0u);
    return 0;
}

// ======== handle PUBACK ========
int handlePuback(TcpConnection *c, std::span<const std::uint8_t> body) {
    std::uint16_t packet_id = 0;
    if (body.size() != 2) {
        fprintf(stderr, "fd=%d invalid PUBACK length %zu\n", c->fd(), body.size());
        return -1;
    }
    packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0) {
        fprintf(stderr, "fd=%d invalid PUBACK packet id 0\n", c->fd());
        return -1;
    }

    Session *sess = c->session;
    if (!sess)
        return -1;
    std::lock_guard delivery(sess->deliveryMutex);
    InflightEntry *e = session_inflight_find(sess, packet_id);

    if (e && e->qos == QoS::AtLeastOnce) {
        session_inflight_remove(sess, packet_id);
        if (g_config.trace_packets)
            printf("fd=%d PUBACK mid=%u, inflight=%zu\n", c->fd(), packet_id,
                   sess->inflight.size());
        sessionFlushQueue(sess, c);
    } else if (e) {
        if (g_config.trace_packets)
            printf("fd=%d PUBACK mid=%u for QoS2 message, ignored\n", c->fd(), packet_id);
    } else {
        if (g_config.trace_packets)
            printf("fd=%d PUBACK mid=%u (unknown, ignored)\n", c->fd(), packet_id);
    }
    return 0;
}

// ======== handle PUBREC ========
// 订阅者收到 QoS2 PUBLISH 后的第一阶段确认：broker 回 PUBREL
int handlePubrec(TcpConnection *c, std::span<const std::uint8_t> body) {
    if (body.size() != 2) {
        fprintf(stderr, "fd=%d invalid PUBREC length %zu\n", c->fd(), body.size());
        return -1;
    }

    const std::uint16_t packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0)
        return -1;

    Session *sess = c->session;
    if (!sess)
        return -1;
    std::lock_guard delivery(sess->deliveryMutex);
    InflightEntry *e = session_inflight_find(sess, packet_id);
    if (!e || e->qos != QoS::ExactlyOnce) {
        if (g_config.trace_packets)
            printf("fd=%d PUBREC mid=%u (unknown, ignored)\n", c->fd(), packet_id);
        return 0;
    }

    if (e->state != InflightState::WaitPubComp) {
        e->state = InflightState::WaitPubComp;
        e->last_sent = edgemq::SteadyClock::now();
        if (!sess->clean_session)
            persistence_save();
    }
    if (sendPubrel(c, packet_id) < 0)
        return -1;

    if (g_config.trace_packets)
        printf("fd=%d PUBREL queued for mid=%u\n", c->fd(), packet_id);
    return 0;
}

// ======== handle PUBREL ========
// 发布者完成 QoS2 第二阶段：此时才真正投递消息，并回 PUBCOMP
int handlePubrel(TcpConnection *c, std::span<const std::uint8_t> body) {
    if (body.size() != 2) {
        fprintf(stderr, "fd=%d invalid PUBREL length %zu\n", c->fd(), body.size());
        return -1;
    }

    const std::uint16_t packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0)
        return -1;

    Session *sess = c->session;
    IncomingQoS2Entry *in = sess ? session_incoming_qos2_find(sess, packet_id) : nullptr;

    if (in) {
        if (g_config.trace_packets)
            printf("fd=%d PUBREL mid=%u -> deliver exactly once\n", c->fd(), packet_id);
        brokerPublish(in->topic, in->payload, QoS::ExactlyOnce, in->retain);
        session_incoming_qos2_remove(sess, packet_id);
    } else {
        // 重复 PUBREL 或未知 id：仍然回 PUBCOMP，避免发布者卡住
        if (g_config.trace_packets)
            printf("fd=%d PUBREL mid=%u (already completed, ignored)\n", c->fd(), packet_id);
    }

    return sendPubcomp(c, packet_id) < 0 ? -1 : 0;
}

// ======== handle PUBCOMP ========
// 订阅者完成 QoS2 第三阶段：清理出站 inflight
int handlePubcomp(TcpConnection *c, std::span<const std::uint8_t> body) {
    if (body.size() != 2) {
        fprintf(stderr, "fd=%d invalid PUBCOMP length %zu\n", c->fd(), body.size());
        return -1;
    }

    const std::uint16_t packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0)
        return -1;

    Session *sess = c->session;
    if (!sess)
        return -1;
    std::lock_guard delivery(sess->deliveryMutex);
    InflightEntry *e = session_inflight_find(sess, packet_id);
    if (e && e->qos == QoS::ExactlyOnce && e->state == InflightState::WaitPubComp) {
        session_inflight_remove(sess, packet_id);
        if (g_config.trace_packets)
            printf("fd=%d PUBCOMP mid=%u, inflight=%zu\n", c->fd(), packet_id,
                   sess->inflight.size());
        sessionFlushQueue(sess, c);
    } else {
        if (g_config.trace_packets)
            printf("fd=%d PUBCOMP mid=%u (unknown, ignored)\n", c->fd(), packet_id);
    }
    return 0;
}

// ============ handle PINGREQ / DISCONNECT ============

// 返回: 0 继续, -1 关闭
int handlePingreq(TcpConnection *c, std::span<const std::uint8_t> body) {
    if (!body.empty()) {
        fprintf(stderr, "fd=%d invalid PINGREQ (len=%zu)\n", c->fd(), body.size());
        return -1;
    }
    // PINGRESP: type=13(0xD0), remaining=0
    const std::uint8_t pkt[2] = {0xD0, 0x00};
    return c->send(pkt, sizeof(pkt)) < 0 ? -1 : 0;
}

int handleDisconnect(TcpConnection *c, std::span<const std::uint8_t> body) {
    if (!body.empty()) {
        fprintf(stderr, "fd=%d invalid DISCONNECT (len=%zu)\n", c->fd(), body.size());
        return -1;
    }
    printf("fd=%d DISCONNECT: client_id='%s' (clean exit)\n", c->fd(),
           c->session ? c->session->client_id : "");
    connection_clear_will(c); // 正常断开不发布 Will
    return -1; // 关闭连接
}

int sendSuback(TcpConnection *c, std::uint16_t packet_id, const std::uint8_t *codes, size_t n) {
    std::uint8_t pkt[1 + 4 + 2 + 64];
    if (n > 64)
        return -1;
    const auto header = codec::encode(static_cast<std::uint8_t>(PacketType::SubAck) << 4, 2 + n);
    if (!header)
        return -1;
    size_t i = header->size;
    memcpy(pkt, header->bytes.data(), i);
    pkt[i++] = static_cast<std::uint8_t>(packet_id >> 8);
    pkt[i++] = static_cast<std::uint8_t>(packet_id & 0xff);
    memcpy(pkt + i, codes, n);
    i += n;
    return c->send(pkt, i);
}

int sendUnsuback(TcpConnection *c, std::uint16_t packet_id) {
    std::uint8_t pkt[4];
    pkt[0] = static_cast<std::uint8_t>(static_cast<std::uint8_t>(PacketType::UnsubAck) << 4);
    pkt[1] = 0x02;
    pkt[2] = static_cast<std::uint8_t>(packet_id >> 8);
    pkt[3] = static_cast<std::uint8_t>(packet_id & 0xff);
    return c->send(pkt, 4);
}

// ======== handle SUBSCRIBE =======
int handleSubscribe(TcpConnection *c, std::span<const std::uint8_t> body, std::uint8_t flags) {
    if (flags != SubscribeFlags) {
        fprintf(stderr, "fd=%d invalid SUBSCRIBE flags 0x%x\n", c->fd(), flags);
        return -1;
    }
    if (body.size() < 2)
        return -1;

    const std::uint16_t packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0)
        return -1;
    body = body.subspan(2);

    if (body.empty()) {
        fprintf(stderr, "fd=%d SUBSCRIBE without filters\n", c->fd());
        return -1;
    }

    struct GrantedSubscription {
        std::string_view filter;
        QoS qos;
    };
    std::array<std::uint8_t, 64> codes{};
    std::array<GrantedSubscription, 64> granted{};
    size_t n = 0;
    size_t granted_count = 0;
    while (!body.empty()) {
        if (n >= codes.size()) {
            fprintf(stderr, "fd=%d too many filters in one SUBSCRIBE\n", c->fd());
            return -1;
        }

        std::string_view filter;
        if (!takeString(body, filter))
            return -1;
        if (body.empty())
            return -1;
        const std::uint8_t requested_qos = body[0];
        body = body.subspan(1);
        // MQTT 3.1.1: 请求 QoS 字节 bit 7-2 必须为 0，且值只能是 0/1/2；
        // 保留值属于 malformed packet，应关闭连接。
        if (!validQoS(requested_qos)) {
            fprintf(stderr, "fd=%d invalid SUBSCRIBE requested QoS 0x%02X\n", c->fd(),
                    requested_qos);
            return -1;
        }
        const QoS qos = qosFromWire(requested_qos);

        if (filter.size() >= MaxFilterLen || !topic_filter_valid(filter)) {
            codes[n++] = SubackFailure;
            continue;
        }
        if (!acl_check_subscribe(c->username, filter)) {
            fprintf(stderr, "fd=%d SUBSCRIBE denied '%.*s'\n", c->fd(),
                    static_cast<int>(filter.size()), filter.data());
            codes[n++] = SubackFailure;
            continue;
        }

        if (subscription_add(c->session, filter, qos) < 0) {
            codes[n++] = SubackFailure;
            continue;
        }

        printf("fd=%d SUBSCRIBE '%.*s' (req_qos=%u)\n", c->fd(), static_cast<int>(filter.size()),
               filter.data(), requested_qos);
        codes[n++] = requested_qos;
        granted[granted_count++] = {filter, qos};
    }

    // MQTT 3.1.1：必须先发 SUBACK，再发由新订阅触发的 retained 消息
    if (sendSuback(c, packet_id, codes.data(), n) < 0)
        return -1;

    for (size_t i = 0; i < granted_count; i++) {
        int delivered = retained_deliver(c->session, granted[i].filter, granted[i].qos);
        if (delivered > 0) {
            printf("fd=%d delivered %d retained message(s) for '%.*s'\n", c->fd(), delivered,
                   static_cast<int>(granted[i].filter.size()), granted[i].filter.data());
        }
    }
    return 0;
}

// ======== handle UNSUBSCRIBE ========
int handleUnsubscribe(TcpConnection *c, std::span<const std::uint8_t> body, std::uint8_t flags) {
    if (flags != UnsubscribeFlags) {
        fprintf(stderr, "fd=%d invalid UNSUBSCRIBE flags 0x%X\n", c->fd(), flags);
        return -1;
    }
    if (body.size() < 2)
        return -1;

    const std::uint16_t packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0)
        return -1;
    body = body.subspan(2);

    while (!body.empty()) {
        std::string_view filter;
        if (!takeString(body, filter))
            return -1;
        if (filter.size() >= MaxFilterLen)
            continue;
        if (subscription_remove(c->session, filter)) {
            printf("fd=%d UNSUBSCRIBE '%.*s'\n", c->fd(), static_cast<int>(filter.size()),
                   filter.data());
        }
    }

    return sendUnsuback(c, packet_id);
}

// 把报文类型转字符串，日志用
const char *packetTypeName(PacketType type) {
    switch (type) {
    case PacketType::Connect:
        return "CONNECT";
    case PacketType::ConnAck:
        return "CONNACK";
    case PacketType::Publish:
        return "PUBLISH";
    case PacketType::PubAck:
        return "PUBACK";
    case PacketType::PubRec:
        return "PUBREC";
    case PacketType::PubRel:
        return "PUBREL";
    case PacketType::PubComp:
        return "PUBCOMP";
    case PacketType::Subscribe:
        return "SUBSCRIBE";
    case PacketType::SubAck:
        return "SUBACK";
    case PacketType::Unsubscribe:
        return "UNSUBSCRIBE";
    case PacketType::UnsubAck:
        return "UNSUBACK";
    case PacketType::PingReq:
        return "PINGREQ";
    case PacketType::PingResp:
        return "PINGRESP";
    case PacketType::Disconnect:
        return "DISCONNECT";
    default:
        return "UNKNOWN";
    }
}

// 校验固定头 flags
bool fixedHeaderFlagsValid(PacketType type, std::uint8_t flags) {
    switch (type) {
    case PacketType::Publish:
        // PUBLISH 的 flags 由 DUP/QoS/RETAIN 决定，不在这里校验
        return true;
    case PacketType::Subscribe:
    case PacketType::Unsubscribe:
    case PacketType::PubRel:
        return flags == 0x02;
    default:
        return flags == 0x00;
    }
}

// 分派一条完整报文；返回 0 继续, -1 关闭
int dispatchPacket(TcpConnection *c, const codec::FixedHeader *hdr,
                   std::span<const std::uint8_t> body) {
    const auto type = static_cast<PacketType>(hdr->type);
    // ---- 状态机： CONNECTING 状态只允许 CONNECT ----
    if (c->state == ConnectionState::Connecting) {
        if (type != PacketType::Connect) {
            fprintf(stderr, "fd=%d protocol violation got %s before CONNECT\n", c->fd(),
                    packetTypeName(type));
            return -1;
        }
        return handleConnect(c, body);
    }

    switch (type) {
    case PacketType::Connect:
        fprintf(stderr, "fd=%d protocol violation: second CONNECT\n", c->fd());
        return -1;
    case PacketType::PingReq:
        return handlePingreq(c, body);
    case PacketType::Disconnect:
        return handleDisconnect(c, body);
    case PacketType::Publish:
        return handlePublish(c, body, hdr->flags);
    case PacketType::PubAck:
        return handlePuback(c, body);
    case PacketType::PubRec:
        return handlePubrec(c, body);
    case PacketType::PubRel:
        return handlePubrel(c, body);
    case PacketType::PubComp:
        return handlePubcomp(c, body);
    case PacketType::Subscribe:
        return handleSubscribe(c, body, hdr->flags);
    case PacketType::Unsubscribe:
        return handleUnsubscribe(c, body, hdr->flags);
    default:
        fprintf(stderr, "fd=%d unhandled packet type %s(%u)\n", c->fd(), packetTypeName(type),
                hdr->type);
        return -1; // 暂时不支持，断开
    }
}

// 判断一条 inflight 是否应该放弃。
// first_sent 在首次发送/重连时设置，不会随重传刷新。
int inflightShouldDrop(const InflightEntry *e, edgemq::TimePoint now, const char **reason) {
    if (g_config.inflight_timeout > std::chrono::milliseconds::zero() &&
        now - e->first_sent >= g_config.inflight_timeout) {
        *reason = "timeout";
        return 1;
    }
    if (g_config.max_inflight_retries > 0 &&
        e->retry_count >= static_cast<std::uint32_t>(g_config.max_inflight_retries)) {
        *reason = "retry limit";
        return 1;
    }
    return 0;
}

} // namespace

void mqtt_publish_will(TcpConnection *c) {
    if (!c || c->will.topic.empty() || c->state != ConnectionState::Connected)
        return;

    printf("fd=%d publish Will topic='%.*s' qos=%u retain=%u\n", c->fd(),
           static_cast<int>(c->will.topic.size()), c->will.topic.data(), wireValue(c->will.qos),
           c->will.retain ? 1u : 0u);
    brokerPublish(c->will.topic, c->will.payload, c->will.qos, c->will.retain);
    // 发布后立即释放，避免 shutdown / destroy 重复发布
    connection_clear_will(c);
}

int mqtt_send_publish(TcpConnection *c, const PublishView &message) {
    return sendPublishPacket(c, message);
}

// 遍历所有会话，重传超时未确认的 QoS1/QoS2 消息，并补发离线队列
void mqtt_retransmit_all(edgemq::TimePoint now) {
    for (const auto &[client_id, session] : brokerState().sessions.entries) {
        (void)client_id;
        Session *s = session.get();
        TcpConnection *c = s->conn;
        if (!c || c->state != ConnectionState::Connected || c->want_close || c->dead)
            continue;

        for (auto &e : s->inflight) {
            const char *reason = nullptr;
            if (inflightShouldDrop(&e, now, &reason)) {
                // 不删除 inflight：QoS1/QoS2 的事务状态要留给重连恢复。
                // 关闭当前连接；clean session 会随连接销毁，持久会话会保留。
                printf("fd=%d inflight mid=%u qos=%u %s, closing connection "
                       "and keeping state (retries=%u)\n",
                       c->fd(), e.packet_id, wireValue(e.qos), reason, e.retry_count);
                connection_mark_dead(c);
                break;
            }

            if (now - e.last_sent < g_config.qos_retry)
                continue;

            if (e.qos == QoS::ExactlyOnce && e.state == InflightState::WaitPubComp) {
                // 已进入 PUBREL 阶段：重发 PUBREL，而不是 PUBLISH
                if (sendPubrel(c, e.packet_id) == 0) {
                    e.last_sent = now;
                    e.retry_count++;
                    printf("fd=%d retransmit PUBREL mid=%u\n", c->fd(), e.packet_id);
                }
                continue;
            }

            // QoS1 / QoS2 PUBLISH 阶段：packet id 不变，DUP=1 重发
            if (sendPublishPacket(c, {e.topic, e.payload, e.qos, e.retain, true, e.packet_id}) ==
                0) {
                e.last_sent = now;
                e.retry_count++;
                printf("fd=%d retransmit PUBLISH mid=%u qos=%u (DUP=1)\n", c->fd(), e.packet_id,
                       wireValue(e.qos));
            }
            // 发送失败（写缓冲满）就保持旧时间，下一轮再试
        }

        if (!c->dead && !s->offline_queue.empty() && c->state == ConnectionState::Connected)
            sessionFlushQueue(s, c);
    }
}

int mqtt_process(TcpConnection *c, bool shared) {
    OutputBatch batch;
    for (;;) {
        const size_t avail = c->input.size();
        if (avail == 0)
            return 0;

        const auto *buf = reinterpret_cast<const std::uint8_t *>(c->input.data());
        const auto [status, hdr] = codec::decode({buf, avail});
        if (status == codec::Status::incomplete)
            return 0;
        if (status == codec::Status::invalid) {
            fprintf(stderr, "fd=%d protocol error: invalid fixed header\n", c->fd());
            return -1;
        }

        const auto type = static_cast<PacketType>(hdr.type);
        if (!fixedHeaderFlagsValid(type, hdr.flags)) {
            fprintf(stderr, "fd=%d invalid flags 0x%X on %s\n", c->fd(), hdr.flags,
                    packetTypeName(type));
            return -1;
        }

        if (avail < hdr.total_len)
            return 0;

        // Leave the first state-changing packet intact for exclusive dispatch.
        // A read-only publish may still modify one destination's QoS state,
        // serialized by that session's deliveryMutex.
        if (shared) {
            const bool publish =
                type == PacketType::Publish && !(hdr.flags & 1) && ((hdr.flags >> 1) & 3) <= 1;
            const bool ack = type == PacketType::PubAck || type == PacketType::PubRec ||
                             type == PacketType::PubComp;
            if (c->state != ConnectionState::Connected ||
                (!publish && !ack && type != PacketType::PingReq))
                return NeedsExclusive;
        }

        if (g_config.trace_packets)
            printf("fd=%d packet: type=%s(%u), flags=0x%X, remaining_length=%u, "
                   "total=%zu\n",
                   c->fd(), packetTypeName(type), hdr.type, hdr.flags, hdr.remaining_length,
                   hdr.total_len);

        const std::span<const std::uint8_t> body{buf + hdr.header_len, hdr.remaining_length};
        if (dispatchPacket(c, &hdr, body) < 0)
            return -1;

        c->input.consume(hdr.total_len);
    }
}

} // namespace edgemq
