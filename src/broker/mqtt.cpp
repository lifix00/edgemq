#include "edgemq/broker/mqtt.hpp"
#include "edgemq/broker/acl.hpp"
#include "edgemq/broker/codec.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt_connection.hpp"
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

namespace {
constexpr std::uint8_t publishFlags(QoS qos, bool dup, bool retain) {
    return static_cast<std::uint8_t>(((dup ? 1u : 0u) << 3) | (wireValue(qos) << 1) |
                                     (retain ? 1u : 0u));
}

} // namespace

namespace {
// 同一批输入中每个目标只入链一次。跨线程目标仍由其 owner 处理可写事件。
class PublishBatch {
    inline static thread_local PublishBatch *active_{};
    PublishBatch *previous_ = active_;
    MqttConnection *flushHead_{};
    // Consecutive QoS 0 frames for a foreign channel use one mailbox append.
    // Reserve the budget per frame, including bytes still staged on this stack.
    MqttConnection *remoteTarget_{};
    size_t stagedBytes_{};
    std::uint8_t stagingBuffer_[4096];

    void postRemote() {
        if (!remoteTarget_)
            return;
        if (!remoteTarget_->channel().owner->postReserved(*remoteTarget_,
                                                          {stagingBuffer_, stagedBytes_}))
            remoteTarget_->broker().connections.retire(
                remoteTarget_); // allocation failed after accepting the batch
        remoteTarget_ = nullptr;
        stagedBytes_ = 0;
    }

  public:
    PublishBatch() { active_ = this; }
    PublishBatch(const PublishBatch &) = delete;
    ~PublishBatch() {
        active_ = previous_;
        postRemote();
        while (flushHead_) {
            auto *connection = flushHead_;
            flushHead_ = connection->takeNextFlush();
            if (!connection->retired() && connection->pendingOutput() && connection->flush() < 0)
                connection->broker().connections.retire(connection);
        }
    }

    static std::uint8_t *stage(MqttConnection *connection, size_t n, std::uint8_t qos) {
        auto *batch = active_;
        if (!batch)
            return nullptr;
        // QoS 1/2 must enter the mailbox while the session lock is held.
        if (batch->remoteTarget_ != connection || qos ||
            n > sizeof(batch->stagingBuffer_) - batch->stagedBytes_)
            batch->postRemote();
        if (qos || n > sizeof(batch->stagingBuffer_))
            return nullptr;
        if (!connection->reserveQueuedBytes(n)) {
            // Post older bytes before retrying the normal, immediate path.
            batch->postRemote();
            return nullptr;
        }
        batch->remoteTarget_ = connection;
        auto *dst = batch->stagingBuffer_ + batch->stagedBytes_;
        batch->stagedBytes_ += n;
        return dst;
    }

    static int schedule(MqttConnection *connection) {
        if (!active_)
            return connection->flush();
        connection->scheduleFlush(active_->flushHead_);
        return 0;
    }
};

// ======== 编码/控制报文辅助 ========
int sendConnack(MqttConnection *connection, bool session_present, ConnackCode return_code) {
    std::uint8_t pkt[4];
    pkt[0] = 0x20; // type=CONNACK, flags=0
    pkt[1] = 0x02; // remaining_length = 2
    pkt[2] = session_present ? 1 : 0;
    pkt[3] = static_cast<std::uint8_t>(return_code);
    return connection->send(pkt, sizeof(pkt));
}

// ==== PUBLISH 编码 ====
int sendPublishPacket(MqttConnection *connection, const PublishView &message) {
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
    const bool remote = connection->onOtherWorker();
    auto *dst = remote ? PublishBatch::stage(connection, total, wireValue(message.qos)) : nullptr;
    if (remote && !dst) {
        const std::uint8_t length[]{static_cast<std::uint8_t>(topic_len >> 8),
                                    static_cast<std::uint8_t>(topic_len)};
        const std::uint8_t id[]{static_cast<std::uint8_t>(message.packet_id >> 8),
                                static_cast<std::uint8_t>(message.packet_id)};
        return connection->channel().owner->post(
                   *connection,
                   {{header->bytes.data(), header->size},
                    length,
                    {reinterpret_cast<const std::uint8_t *>(message.topic.data()), topic_len},
                    {id, message.qos != QoS::AtMostOnce ? 2u : 0u},
                    message.payload})
                   ? 0
                   : -1;
    }

    // 整包预留，避免缓冲不足时留下半条 PUBLISH。
    if (!remote) {
        if (!connection->reserveOutput(total))
            return -1;
        dst = reinterpret_cast<std::uint8_t *>(connection->outputTail());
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
    connection->commitOutput(total);
    return PublishBatch::schedule(connection);
}

// QoS 1/2 的四字节确认报文与下行 PUBLISH 共用同一条有序发送队列。
int sendPidAck(MqttConnection *connection, std::uint8_t first_byte, std::uint16_t packet_id) {
    if (connection->onOtherWorker()) {
        const std::uint8_t ack[]{first_byte, 2, static_cast<std::uint8_t>(packet_id >> 8),
                                 static_cast<std::uint8_t>(packet_id)};
        return connection->channel().owner->post(*connection, {ack}) ? 0 : -1;
    }
    if (!connection->reserveOutput(4))
        return -1;
    auto *dst = reinterpret_cast<std::uint8_t *>(connection->outputTail());
    dst[0] = first_byte;
    dst[1] = 2;
    dst[2] = static_cast<std::uint8_t>(packet_id >> 8);
    dst[3] = static_cast<std::uint8_t>(packet_id);
    connection->commitOutput(4);
    return PublishBatch::schedule(connection);
}

int sendPubrec(MqttConnection *connection, std::uint16_t packet_id) {
    return sendPidAck(connection, 0x50, packet_id);
}
int sendPubrel(MqttConnection *connection, std::uint16_t packet_id) {
    return sendPidAck(connection, 0x62, packet_id);
}
int sendPubcomp(MqttConnection *connection, std::uint16_t packet_id) {
    return sendPidAck(connection, 0x70, packet_id);
}

// 统一入口：先处理 retained 存储，再向现有订阅者实时转发。
// 实时转发的 RETAIN 必须为 0；retained 消息只在新订阅时以 RETAIN=1 投递。
void brokerPublish(BrokerState &state, std::string_view topic,
                   std::span<const std::uint8_t> payload, QoS qos, bool retain) {
    if (retain) {
        if (state.retained.store(topic, payload, qos) < 0) {
            fprintf(stderr, "failed to store retained message for '%.*s'\n",
                    static_cast<int>(topic.size()), topic.data());
        }
    }
    // 没有订阅者时不需要走 trie；QoS0 消息直接丢弃，QoS1/2 仍由调用方回 ACK。
    if (state.subscriptions.count() == 0)
        return;
    state.subscriptions.deliver(topic, payload, qos);
}

// 把会话离线队列里的消息搬进 inflight 并发送
void flushOfflineQueue(Session *s, MqttConnection *connection) {
    while (auto *e = s->promoteQueued()) {
        if (sendPublishPacket(connection,
                              {e->topic, e->payload, e->qos, e->retain, false, e->packet_id}) < 0)
            break; // 保留 inflight，后续重传
    }
}

// 持久会话重连：先原 packet id + DUP=1 重发未确认消息，再补发离线队列
void resumeSession(Session *s, MqttConnection *connection) {
    const auto now = edgemq::SteadyClock::now();
    for (auto &e : s->pendingDeliveries()) {
        // 新连接上重新开始计算 ACK 超时和重试次数；
        // 离线期间不把旧连接上的等待时间算到新连接头上。
        e.first_sent = now;
        e.retry_count = 0;

        if (e.qos == QoS::ExactlyOnce && e.state == InflightState::WaitPubComp) {
            // 已经进入 PUBREL 阶段，重连后重发 PUBREL
            if (sendPubrel(connection, e.packet_id) == 0)
                e.last_sent = now;
        } else if (sendPublishPacket(
                       connection, {e.topic, e.payload, e.qos, e.retain, true, e.packet_id}) == 0) {
            // QoS1 或 QoS2 的 PUBLISH 阶段：DUP=1 重发
            e.last_sent = now;
        }
    }

    // 入站 QoS2：已经回过 PUBREC 但还没等到 PUBREL 的消息，重连后补发 PUBREC
    for (const auto &entry : s->incomingPackets())
        sendPubrec(connection, entry.packet_id);

    flushOfflineQueue(s, connection);
}

// 把 CONNECT 中的 Will 复制到连接；失败返回 -1
int storeWill(MqttConnection *connection, const ConnectView &connectRequest) {
    if (!connectRequest.has_will)
        return 0;

    if (connectRequest.will_topic.empty() ||
        connectRequest.will_topic.find('+') != std::string_view::npos ||
        connectRequest.will_topic.find('#') != std::string_view::npos) {
        fprintf(stderr, "fd=%d invalid Will topic\n", connection->fd());
        return -1;
    }

    try {
        connection->protocol().will = {};
        connection->protocol().will.topic.assign(connectRequest.will_topic.data(),
                                                 connectRequest.will_topic.size());
        if (!connectRequest.will_payload.empty())
            connection->protocol().will.payload.assign(connectRequest.will_payload.begin(),
                                                       connectRequest.will_payload.end());
    } catch (const std::bad_alloc &) {
        return -1;
    }
    connection->protocol().will.qos = connectRequest.will_qos;
    connection->protocol().will.retain = connectRequest.will_retain;
    return 0;
}

// 返回: 0 继续, -1 关闭连接
int handleConnect(MqttConnection *connection, std::span<const std::uint8_t> body) {
    auto &state = connection->broker();
    // 状态检查：必须处于 CONNECTING
    if (connection->protocol().connected()) {
        fprintf(stderr, "fd=%d protocol violation: CONNECT after CONNECT\n", connection->fd());
        return -1;
    }

    const auto decoded = decodeConnect(body);
    if (!decoded) {
        fprintf(stderr, "fd=%d malformed CONNECT\n", connection->fd());
        return -1;
    }
    const ConnectView &connectRequest = *decoded;

    // 协议级别校验
    if (connectRequest.proto_level != 4) {
        fprintf(stderr, "fd=%d unsupported protocol level %u\n", connection->fd(),
                connectRequest.proto_level);
        sendConnack(connection, false, ConnackCode::BadProtocolVersion);
        connection->closeAfterFlush();
        return -1; // 发完就关
    }

    // 用户名密码认证（可选）
    if (state.config.auth_username) {
        const std::string_view expected_user{state.config.auth_username};
        bool ok = connectRequest.has_username && connectRequest.username == expected_user;

        if (ok && state.config.auth_password) {
            const std::string_view expected_pass{state.config.auth_password};
            ok = connectRequest.has_password &&
                 connectRequest.password.size() == expected_pass.size() &&
                 std::equal(connectRequest.password.begin(), connectRequest.password.end(),
                            reinterpret_cast<const std::uint8_t *>(expected_pass.data()));
        }

        if (!ok) {
            fprintf(stderr, "fd=%d authentication failed\n", connection->fd());
            sendConnack(connection, false, ConnackCode::BadCredentials);
            connection->closeAfterFlush();
            return -1;
        }
    }

    // 授权身份：启用认证时用配置的用户；未启用认证时一律视为 anonymous，
    // 不信任 CONNECT 里客户端自报的 username，避免 ACL 被冒充。
    const char *identity = state.config.auth_username ? state.config.auth_username : "anonymous";
    snprintf(connection->protocol().authenticatedUser,
             sizeof(connection->protocol().authenticatedUser), "%s", identity);

    // Will 本质上是发布，CONNECT 阶段先做写权限检查。
    if (connectRequest.has_will && !state.acl.canPublish(connection->protocol().authenticatedUser,
                                                         connectRequest.will_topic)) {
        fprintf(stderr, "fd=%d Will topic denied\n", connection->fd());
        sendConnack(connection, false, ConnackCode::NotAuthorized);
        connection->closeAfterFlush();
        return -1;
    }

    // Client ID 校验
    if (connectRequest.client_id.empty() && !connectRequest.clean_session) {
        fprintf(stderr, "fd=%d empty client id with clean_session=0\n", connection->fd());
        sendConnack(connection, false, ConnackCode::IdentifierRejected);
        connection->closeAfterFlush();
        return -1;
    }

    if (connectRequest.client_id.size() >= MaxClientIdLen) {
        fprintf(stderr, "fd=%d client id too long (%zu bytes)\n", connection->fd(),
                connectRequest.client_id.size());
        sendConnack(connection, false, ConnackCode::IdentifierRejected);
        connection->closeAfterFlush();
        return -1;
    }

    if (storeWill(connection, connectRequest) < 0)
        return -1;
    connection->protocol().keepAliveSeconds = connectRequest.keep_alive;

    char client_id[MaxClientIdLen];
    if (connectRequest.client_id.empty()) {
        // 空 client id + clean_session=1：由 broker 生成唯一 id，避免会话冲突
        snprintf(client_id, sizeof(client_id), "$auto-%u", state.sessions.nextClientId());
    } else {
        memcpy(client_id, connectRequest.client_id.data(), connectRequest.client_id.size());
        client_id[connectRequest.client_id.size()] = '\0';
    }

    auto [s, session_present] = state.sessions.connect(
        *connection, client_id, connectRequest.clean_session, connectRequest.keep_alive);
    if (!s) {
        sendConnack(connection, false, ConnackCode::ServerUnavailable);
        connection->closeAfterFlush();
        return -1;
    }
    printf("fd=%d CONNECT: client_id='%s', clean=%u, keepalive=%u, proto=%u, "
           "session_present=%u\n",
           connection->fd(), s->clientId(), connectRequest.clean_session ? 1u : 0u,
           connectRequest.keep_alive, connectRequest.proto_level, session_present ? 1u : 0u);

    // 发送 CONNACK 接受
    if (sendConnack(connection, session_present, ConnackCode::Accepted) < 0)
        return -1;

    if (session_present)
        resumeSession(s, connection);

    return 0;
}

// ======= handle PUBLISH ========
int handlePublish(MqttConnection *connection, std::span<const std::uint8_t> body,
                  std::uint8_t flags) {
    const auto decoded = decodePublish(body, flags);
    if (!decoded) {
        fprintf(stderr, "fd=%d malformed PUBLISH\n", connection->fd());
        return -1;
    }
    const PublishView &p = *decoded;

    if (connection->broker().acl.enabled() &&
        !connection->broker().acl.canPublish(connection->protocol().authenticatedUser, p.topic)) {
        fprintf(stderr, "fd=%d PUBLISH denied topic='%.*s'\n", connection->fd(),
                static_cast<int>(p.topic.size()), p.topic.data());
        return -1;
    }

    countReceived();
    if (connection->broker().config.trace_packets)
        printf("fd=%d PUBLISH topic='%.*s' payload=%zu bytes qos=%u retain=%u\n", connection->fd(),
               static_cast<int>(p.topic.size()), p.topic.data(), p.payload.size(), wireValue(p.qos),
               p.retain ? 1u : 0u);

    Session *session = connection->protocol().session();
    if (!session)
        return -1;

    // QoS2 第一阶段：保存消息，回 PUBREC，等 PUBREL 后再投递
    if (p.qos == QoS::ExactlyOnce) {
        if (session->findIncoming(p.packet_id)) {
            // 重复 PUBLISH：消息已在等 PUBREL，只重发 PUBREC
            if (connection->broker().config.trace_packets)
                printf("fd=%d duplicate QoS2 PUBLISH mid=%u, resend PUBREC\n", connection->fd(),
                       p.packet_id);
            return sendPubrec(connection, p.packet_id) < 0 ? -1 : 0;
        }

        if (!session->addIncoming(p.packet_id, p.retain, p.topic, p.payload)) {
            fprintf(stderr, "fd=%d incoming QoS2 table full\n", connection->fd());
            return -1;
        }

        if (sendPubrec(connection, p.packet_id) < 0)
            return -1;
        if (connection->broker().config.trace_packets)
            printf("fd=%d PUBREC queued for mid=%u (wait PUBREL)\n", connection->fd(), p.packet_id);
        return 0;
    }

    // QoS0 或 QoS1：先完成 retained 存储 / 离线入队 / 转发，
    // 再将 PUBACK 入队。快照由 persistence_tick 异步合并写出。
    brokerPublish(connection->broker(), p.topic, p.payload, p.qos, p.retain);

    if (p.qos == QoS::AtLeastOnce) {
        if (sendPidAck(connection, 0x40, p.packet_id) < 0)
            return -1;
        if (connection->broker().config.trace_packets)
            printf("fd=%d PUBACK queued for mid=%u\n", connection->fd(), p.packet_id);
    }

    if (connection->broker().config.trace_packets)
        printf("fd=%d PUBLISH handled (retain=%u)\n", connection->fd(), p.retain ? 1u : 0u);
    return 0;
}

// ======== handle PUBACK ========
int handlePuback(MqttConnection *connection, std::span<const std::uint8_t> body) {
    std::uint16_t packet_id = 0;
    if (body.size() != 2) {
        fprintf(stderr, "fd=%d invalid PUBACK length %zu\n", connection->fd(), body.size());
        return -1;
    }
    packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0) {
        fprintf(stderr, "fd=%d invalid PUBACK packet id 0\n", connection->fd());
        return -1;
    }

    Session *session = connection->protocol().session();
    if (!session)
        return -1;
    auto delivery = session->lockDelivery();
    InflightEntry *e = session->findInflight(packet_id);

    if (e && e->qos == QoS::AtLeastOnce) {
        session->removeInflight(packet_id);
        if (connection->broker().config.trace_packets)
            printf("fd=%d PUBACK mid=%u, inflight=%zu\n", connection->fd(), packet_id,
                   session->pendingDeliveries().size());
        flushOfflineQueue(session, connection);
    } else if (e) {
        if (connection->broker().config.trace_packets)
            printf("fd=%d PUBACK mid=%u for QoS2 message, ignored\n", connection->fd(), packet_id);
    } else {
        if (connection->broker().config.trace_packets)
            printf("fd=%d PUBACK mid=%u (unknown, ignored)\n", connection->fd(), packet_id);
    }
    return 0;
}

// ======== handle PUBREC ========
// 订阅者收到 QoS2 PUBLISH 后的第一阶段确认：broker 回 PUBREL
int handlePubrec(MqttConnection *connection, std::span<const std::uint8_t> body) {
    if (body.size() != 2) {
        fprintf(stderr, "fd=%d invalid PUBREC length %zu\n", connection->fd(), body.size());
        return -1;
    }

    const std::uint16_t packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0)
        return -1;

    Session *session = connection->protocol().session();
    if (!session)
        return -1;
    auto delivery = session->lockDelivery();
    InflightEntry *e = session->findInflight(packet_id);
    if (!e || e->qos != QoS::ExactlyOnce) {
        if (connection->broker().config.trace_packets)
            printf("fd=%d PUBREC mid=%u (unknown, ignored)\n", connection->fd(), packet_id);
        return 0;
    }

    if (e->state != InflightState::WaitPubComp) {
        e->state = InflightState::WaitPubComp;
        e->last_sent = edgemq::SteadyClock::now();
        if (!session->clean())
            connection->broker().persistence.markDirty();
    }
    if (sendPubrel(connection, packet_id) < 0)
        return -1;

    if (connection->broker().config.trace_packets)
        printf("fd=%d PUBREL queued for mid=%u\n", connection->fd(), packet_id);
    return 0;
}

// ======== handle PUBREL ========
// 发布者完成 QoS2 第二阶段：此时才真正投递消息，并回 PUBCOMP
int handlePubrel(MqttConnection *connection, std::span<const std::uint8_t> body) {
    if (body.size() != 2) {
        fprintf(stderr, "fd=%d invalid PUBREL length %zu\n", connection->fd(), body.size());
        return -1;
    }

    const std::uint16_t packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0)
        return -1;

    Session *session = connection->protocol().session();
    IncomingQoS2Entry *in = session ? session->findIncoming(packet_id) : nullptr;

    if (in) {
        if (connection->broker().config.trace_packets)
            printf("fd=%d PUBREL mid=%u -> deliver exactly once\n", connection->fd(), packet_id);
        brokerPublish(connection->broker(), in->topic, in->payload, QoS::ExactlyOnce, in->retain);
        session->removeIncoming(packet_id);
    } else {
        // 重复 PUBREL 或未知 id：仍然回 PUBCOMP，避免发布者卡住
        if (connection->broker().config.trace_packets)
            printf("fd=%d PUBREL mid=%u (already completed, ignored)\n", connection->fd(),
                   packet_id);
    }

    return sendPubcomp(connection, packet_id) < 0 ? -1 : 0;
}

// ======== handle PUBCOMP ========
// 订阅者完成 QoS2 第三阶段：清理出站 inflight
int handlePubcomp(MqttConnection *connection, std::span<const std::uint8_t> body) {
    if (body.size() != 2) {
        fprintf(stderr, "fd=%d invalid PUBCOMP length %zu\n", connection->fd(), body.size());
        return -1;
    }

    const std::uint16_t packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0)
        return -1;

    Session *session = connection->protocol().session();
    if (!session)
        return -1;
    auto delivery = session->lockDelivery();
    InflightEntry *e = session->findInflight(packet_id);
    if (e && e->qos == QoS::ExactlyOnce && e->state == InflightState::WaitPubComp) {
        session->removeInflight(packet_id);
        if (connection->broker().config.trace_packets)
            printf("fd=%d PUBCOMP mid=%u, inflight=%zu\n", connection->fd(), packet_id,
                   session->pendingDeliveries().size());
        flushOfflineQueue(session, connection);
    } else {
        if (connection->broker().config.trace_packets)
            printf("fd=%d PUBCOMP mid=%u (unknown, ignored)\n", connection->fd(), packet_id);
    }
    return 0;
}

// ============ handle PINGREQ / DISCONNECT ============

// 返回: 0 继续, -1 关闭
int handlePingreq(MqttConnection *connection, std::span<const std::uint8_t> body) {
    if (!body.empty()) {
        fprintf(stderr, "fd=%d invalid PINGREQ (len=%zu)\n", connection->fd(), body.size());
        return -1;
    }
    // PINGRESP: type=13(0xD0), remaining=0
    const std::uint8_t pkt[2] = {0xD0, 0x00};
    return connection->send(pkt, sizeof(pkt)) < 0 ? -1 : 0;
}

int handleDisconnect(MqttConnection *connection, std::span<const std::uint8_t> body) {
    if (!body.empty()) {
        fprintf(stderr, "fd=%d invalid DISCONNECT (len=%zu)\n", connection->fd(), body.size());
        return -1;
    }
    printf("fd=%d DISCONNECT: client_id='%s' (clean exit)\n", connection->fd(),
           connection->protocol().session() ? connection->protocol().session()->clientId() : "");
    connection->protocol().will = {}; // 正常断开不发布 Will
    return -1; // 关闭连接
}

int sendSuback(MqttConnection *connection, std::uint16_t packet_id, const std::uint8_t *codes,
               size_t n) {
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
    return connection->send(pkt, i);
}

int sendUnsuback(MqttConnection *connection, std::uint16_t packet_id) {
    std::uint8_t pkt[4];
    pkt[0] = static_cast<std::uint8_t>(static_cast<std::uint8_t>(PacketType::UnsubAck) << 4);
    pkt[1] = 0x02;
    pkt[2] = static_cast<std::uint8_t>(packet_id >> 8);
    pkt[3] = static_cast<std::uint8_t>(packet_id & 0xff);
    return connection->send(pkt, 4);
}

// ======== handle SUBSCRIBE =======
int handleSubscribe(MqttConnection *connection, std::span<const std::uint8_t> body,
                    std::uint8_t flags) {
    auto &state = connection->broker();
    if (flags != SubscribeFlags) {
        fprintf(stderr, "fd=%d invalid SUBSCRIBE flags 0x%x\n", connection->fd(), flags);
        return -1;
    }
    if (body.size() < 2)
        return -1;

    const std::uint16_t packet_id = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    if (packet_id == 0)
        return -1;
    body = body.subspan(2);

    if (body.empty()) {
        fprintf(stderr, "fd=%d SUBSCRIBE without filters\n", connection->fd());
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
            fprintf(stderr, "fd=%d too many filters in one SUBSCRIBE\n", connection->fd());
            return -1;
        }

        std::string_view filter;
        if (!readMqttString(body, filter))
            return -1;
        if (body.empty())
            return -1;
        const std::uint8_t requested_qos = body[0];
        body = body.subspan(1);
        // MQTT 3.1.1: 请求 QoS 字节 bit 7-2 必须为 0，且值只能是 0/1/2；
        // 保留值属于 malformed packet，应关闭连接。
        if (!validQoS(requested_qos)) {
            fprintf(stderr, "fd=%d invalid SUBSCRIBE requested QoS 0x%02X\n", connection->fd(),
                    requested_qos);
            return -1;
        }
        const QoS qos = qosFromWire(requested_qos);

        if (filter.size() >= MaxFilterLen || !validTopicFilter(filter)) {
            codes[n++] = SubackFailure;
            continue;
        }
        if (!state.acl.canSubscribe(connection->protocol().authenticatedUser, filter)) {
            fprintf(stderr, "fd=%d SUBSCRIBE denied '%.*s'\n", connection->fd(),
                    static_cast<int>(filter.size()), filter.data());
            codes[n++] = SubackFailure;
            continue;
        }

        if (state.subscriptions.add(connection->protocol().session(), filter, qos) < 0) {
            codes[n++] = SubackFailure;
            continue;
        }

        printf("fd=%d SUBSCRIBE '%.*s' (req_qos=%u)\n", connection->fd(),
               static_cast<int>(filter.size()), filter.data(), requested_qos);
        codes[n++] = requested_qos;
        granted[granted_count++] = {filter, qos};
    }

    // MQTT 3.1.1：必须先发 SUBACK，再发由新订阅触发的 retained 消息
    if (sendSuback(connection, packet_id, codes.data(), n) < 0)
        return -1;

    for (size_t i = 0; i < granted_count; i++) {
        int delivered = state.retained.deliver(connection->protocol().session(), granted[i].filter,
                                               granted[i].qos);
        if (delivered > 0) {
            printf("fd=%d delivered %d retained message(s) for '%.*s'\n", connection->fd(),
                   delivered, static_cast<int>(granted[i].filter.size()), granted[i].filter.data());
        }
    }
    return 0;
}

// ======== handle UNSUBSCRIBE ========
int handleUnsubscribe(MqttConnection *connection, std::span<const std::uint8_t> body,
                      std::uint8_t flags) {
    auto &state = connection->broker();
    if (flags != UnsubscribeFlags) {
        fprintf(stderr, "fd=%d invalid UNSUBSCRIBE flags 0x%X\n", connection->fd(), flags);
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
        if (!readMqttString(body, filter))
            return -1;
        if (filter.size() >= MaxFilterLen)
            continue;
        if (state.subscriptions.remove(connection->protocol().session(), filter)) {
            printf("fd=%d UNSUBSCRIBE '%.*s'\n", connection->fd(), static_cast<int>(filter.size()),
                   filter.data());
        }
    }

    return sendUnsuback(connection, packet_id);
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
int dispatchPacket(MqttConnection *connection, const codec::FixedHeader *header,
                   std::span<const std::uint8_t> body) {
    const auto type = static_cast<PacketType>(header->type);
    // ---- 状态机： CONNECTING 状态只允许 CONNECT ----
    if (!connection->protocol().connected()) {
        if (type != PacketType::Connect) {
            fprintf(stderr, "fd=%d protocol violation got %s before CONNECT\n", connection->fd(),
                    packetTypeName(type));
            return -1;
        }
        return handleConnect(connection, body);
    }

    switch (type) {
    case PacketType::Connect:
        fprintf(stderr, "fd=%d protocol violation: second CONNECT\n", connection->fd());
        return -1;
    case PacketType::PingReq:
        return handlePingreq(connection, body);
    case PacketType::Disconnect:
        return handleDisconnect(connection, body);
    case PacketType::Publish:
        return handlePublish(connection, body, header->flags);
    case PacketType::PubAck:
        return handlePuback(connection, body);
    case PacketType::PubRec:
        return handlePubrec(connection, body);
    case PacketType::PubRel:
        return handlePubrel(connection, body);
    case PacketType::PubComp:
        return handlePubcomp(connection, body);
    case PacketType::Subscribe:
        return handleSubscribe(connection, body, header->flags);
    case PacketType::Unsubscribe:
        return handleUnsubscribe(connection, body, header->flags);
    default:
        fprintf(stderr, "fd=%d unhandled packet type %s(%u)\n", connection->fd(),
                packetTypeName(type), header->type);
        return -1; // 暂时不支持，断开
    }
}

// 判断一条 inflight 是否应该放弃。
// first_sent 在首次发送/重连时设置，不会随重传刷新。
int inflightShouldDrop(const BrokerConfig &config, const InflightEntry *e, edgemq::TimePoint now,
                       const char **reason) {
    if (config.inflight_timeout > std::chrono::milliseconds::zero() &&
        now - e->first_sent >= config.inflight_timeout) {
        *reason = "timeout";
        return 1;
    }
    if (config.max_inflight_retries > 0 &&
        e->retry_count >= static_cast<std::uint32_t>(config.max_inflight_retries)) {
        *reason = "retry limit";
        return 1;
    }
    return 0;
}

} // namespace

void publishWill(MqttConnection *connection) {
    if (!connection || connection->protocol().will.topic.empty() ||
        !connection->protocol().connected())
        return;

    printf("fd=%d publish Will topic='%.*s' qos=%u retain=%u\n", connection->fd(),
           static_cast<int>(connection->protocol().will.topic.size()),
           connection->protocol().will.topic.data(), wireValue(connection->protocol().will.qos),
           connection->protocol().will.retain ? 1u : 0u);
    brokerPublish(connection->broker(), connection->protocol().will.topic,
                  connection->protocol().will.payload, connection->protocol().will.qos,
                  connection->protocol().will.retain);
    // 发布后立即释放，避免 shutdown / destroy 重复发布
    connection->protocol().will = {};
}

int sendPublish(MqttConnection *connection, const PublishView &message) {
    return sendPublishPacket(connection, message);
}

// 遍历所有会话，重传超时未确认的 QoS1/QoS2 消息，并补发离线队列
void retryMessages(BrokerState &state, edgemq::TimePoint now) {
    for (const auto &[client_id, session] : state.sessions) {
        (void)client_id;
        Session *s = session.get();
        MqttConnection *connection = s->connection();
        if (!connection || !connection->protocol().connected() || connection->closing() ||
            connection->retired())
            continue;

        for (auto &e : s->pendingDeliveries()) {
            const char *reason = nullptr;
            if (inflightShouldDrop(state.config, &e, now, &reason)) {
                // 不删除 inflight：QoS1/QoS2 的事务状态要留给重连恢复。
                // 关闭当前连接；clean session 会随连接销毁，持久会话会保留。
                printf("fd=%d inflight mid=%u qos=%u %s, closing connection "
                       "and keeping state (retries=%u)\n",
                       connection->fd(), e.packet_id, wireValue(e.qos), reason, e.retry_count);
                connection->broker().connections.retire(connection);
                break;
            }

            if (now - e.last_sent < state.config.qos_retry)
                continue;

            if (e.qos == QoS::ExactlyOnce && e.state == InflightState::WaitPubComp) {
                // 已进入 PUBREL 阶段：重发 PUBREL，而不是 PUBLISH
                if (sendPubrel(connection, e.packet_id) == 0) {
                    e.last_sent = now;
                    e.retry_count++;
                    printf("fd=%d retransmit PUBREL mid=%u\n", connection->fd(), e.packet_id);
                }
                continue;
            }

            // QoS1 / QoS2 PUBLISH 阶段：packet id 不变，DUP=1 重发
            if (sendPublishPacket(connection,
                                  {e.topic, e.payload, e.qos, e.retain, true, e.packet_id}) == 0) {
                e.last_sent = now;
                e.retry_count++;
                printf("fd=%d retransmit PUBLISH mid=%u qos=%u (DUP=1)\n", connection->fd(),
                       e.packet_id, wireValue(e.qos));
            }
            // 发送失败（写缓冲满）就保持旧时间，下一轮再试
        }

        if (!connection->retired() && !s->queuedMessages().empty() &&
            connection->protocol().connected())
            flushOfflineQueue(s, connection);
    }
}

DispatchResult processPackets(MqttConnection *connection, RoutingAccess access) {
    PublishBatch batch;
    const auto receivedAt = SteadyClock::now();
    for (;;) {
        const size_t avail = connection->input().size();
        if (avail == 0)
            return DispatchResult::Complete;

        const auto *buf = reinterpret_cast<const std::uint8_t *>(connection->input().data());
        const auto [status, header] = codec::decode({buf, avail});
        if (status == codec::Status::incomplete)
            return DispatchResult::Complete;
        if (status == codec::Status::invalid) {
            fprintf(stderr, "fd=%d protocol error: invalid fixed header\n", connection->fd());
            return DispatchResult::Close;
        }

        const auto type = static_cast<PacketType>(header.type);
        if (!fixedHeaderFlagsValid(type, header.flags)) {
            fprintf(stderr, "fd=%d invalid flags 0x%X on %s\n", connection->fd(), header.flags,
                    packetTypeName(type));
            return DispatchResult::Close;
        }

        if (avail < header.total_len)
            return DispatchResult::Complete;

        // Leave the first state-changing packet intact for exclusive dispatch.
        // A read-only publish may still modify one destination's QoS state,
        // serialized by that session's delivery lock.
        if (access == RoutingAccess::Shared) {
            const bool publish = type == PacketType::Publish && !(header.flags & 1) &&
                                 ((header.flags >> 1) & 3) <= 1;
            const bool ack = type == PacketType::PubAck || type == PacketType::PubRec ||
                             type == PacketType::PubComp;
            if (!connection->protocol().connected() ||
                (!publish && !ack && type != PacketType::PingReq))
                return DispatchResult::NeedsWriteLock;
        }

        if (connection->broker().config.trace_packets)
            printf("fd=%d packet: type=%s(%u), flags=0x%X, remaining_length=%u, "
                   "total=%zu\n",
                   connection->fd(), packetTypeName(type), header.type, header.flags,
                   header.remaining_length, header.total_len);

        const std::span<const std::uint8_t> body{buf + header.header_len, header.remaining_length};
        if (dispatchPacket(connection, &header, body) < 0)
            return DispatchResult::Close;

        connection->consumePacket(header.total_len, receivedAt);
    }
}

} // namespace edgemq
